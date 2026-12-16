from datetime import timedelta
from decimal import Decimal
from django.test import TestCase, RequestFactory
from django.utils import timezone
from users.models import TelegramUser


class ActivityTests(TestCase):
    def setUp(self):
        self.user = TelegramUser.objects.create(tg_user_id=891234001)

    def test_daily_activity_deduplicates_and_summary_counts_people(self):
        from dashboard.activity import record_activity, summary
        record_activity(self.user, feature='open')
        record_activity(self.user, feature='open')
        report = summary(use_cache=False)
        self.assertEqual(report['dau'], 1)
        self.assertEqual(report['online_5m'], 1)
        self.assertEqual(report['days'][-1]['people'], 1)

    def test_cost_ingestion_is_idempotent_and_unknown_not_zero(self):
        from dashboard.activity import ingest_ai_usage, ai_report
        ingest_ai_usage(event_key='synthetic-1', channel='text', tariff='solo', provider='synthetic', cost=None)
        ingest_ai_usage(event_key='synthetic-1', channel='text', tariff='solo', provider='synthetic', cost=None)
        report = ai_report()
        self.assertEqual(report[0]['calls'], 1)
        self.assertEqual(report[0]['unknown_costs'], 1)
        self.assertIsNone(report[0]['cost'])

    def test_retention_uses_only_mature_calendar_day_cohorts(self):
        from dashboard.activity import record_activity, retention_report
        from dashboard.models import ActivityDay
        midnight = timezone.localtime().replace(hour=0, minute=0, second=0, microsecond=0)
        other = TelegramUser.objects.create(tg_user_id=891234002)
        for index, days in enumerate((1, 7, 30)):
            with self.subTest(days=days):
                ActivityDay.objects.filter(user__in=[self.user, other]).delete()
                for user in (self.user, other):
                    record_activity(user, feature='transaction_confirmed', at=midnight-timedelta(days=days, hours=1))
                record_activity(self.user, feature='transaction_confirmed', at=midnight-timedelta(minutes=1))
                pending = retention_report(now=midnight-timedelta(microseconds=1))[index]
                self.assertEqual((pending['denominator'], pending['numerator'], pending['percent']), (0, 0, None))
                closed = retention_report(now=midnight)[index]
                self.assertEqual((closed['denominator'], closed['numerator'], closed['percent']), (2, 1, 50))

    def test_first_transaction_deduplicates_across_sessions(self):
        from miniapp.funnel import record_server_event
        from miniapp.models import AcquisitionSession, FunnelEvent
        for _ in range(2):
            session = AcquisitionSession.objects.create(user=self.user, expires_at=timezone.now()+timedelta(days=1))
            record_server_event(acquisition=session, user=self.user, event_name='first_transaction_confirmed', idempotency_key='first:same')
        self.assertEqual(FunnelEvent.objects.filter(event_name='first_transaction_confirmed').count(), 1)
        from dashboard.models import ActivityDay
        # Funnel replays must not manufacture activity without an actual commit.
        self.assertFalse(ActivityDay.objects.filter(user=self.user, feature='transaction_confirmed').exists())

    def test_business_report_keeps_currencies_and_refund_clock(self):
        from subscriptions.models import Payment
        from dashboard.activity import business_report
        now = timezone.now()
        Payment.objects.create(user=self.user, amount=100, currency='UAH', status='paid', paid_at=now)
        Payment.objects.create(user=self.user, amount=5, currency='USD', status='paid', paid_at=now)
        old = Payment.objects.create(user=self.user, amount=20, currency='UAH', status='refunded',
            paid_at=now-timedelta(days=40), provider_modified_at=now-timedelta(days=35),
            raw_payload={'refund_request': {'status':'success', 'processed_at':now.isoformat()}})
        Payment.objects.filter(pk=old.pk).update(created_at=now-timedelta(days=400))
        rows = {r['currency']:r for r in business_report(now=now+timedelta(seconds=1))['cash']}
        self.assertEqual(rows['UAH']['net'], Decimal('80'))
        self.assertEqual(rows['USD']['net'], Decimal('5'))

    def test_same_window_refund_preserves_capture_and_payer(self):
        from subscriptions.models import Payment
        from dashboard.activity import business_report
        now = timezone.now()
        Payment.objects.create(user=self.user, amount=499, currency='UAH', status='refunded',
            paid_at=now-timedelta(days=2), provider_modified_at=now-timedelta(days=1),
            raw_payload={'refund_request': {'status':'success', 'processed_at':(now-timedelta(days=1)).isoformat()}})
        Payment.objects.create(user=self.user, amount=90, currency='UAH', status='manual_confirmed', paid_at=now-timedelta(days=1))
        row, = business_report(now=now)['cash']
        self.assertEqual((row['gross'],row['refunds'],row['net']), (499,499,0))
        self.assertEqual((row['payers'],row['arppu_30d']), (1,499))

    def test_currency_counts_and_bad_refund_dates_survive_sql_aggregation(self):
        from dashboard.activity import business_report
        from subscriptions.models import Payment
        now = timezone.now()
        for currency in ('USD', 'UAH'):
            Payment.objects.create(user=self.user, amount=25, currency=currency, status='paid', paid_at=now)
        for bad in ('2026-02-31T01:00:00+00:00', '2026-09-05T12:00:00', 'broken', None):
            Payment.objects.create(user=self.user, amount=3, currency='USD', status='refunded',
                paid_at=now-timedelta(days=400), raw_payload={'refund_request': {'status':'success', 'processed_at':bad}})
        report = business_report(now=now+timedelta(seconds=1))
        self.assertEqual(report['refunds_unknown_date'], 4)
        rows = {r['currency']: r for r in report['cash']}
        self.assertEqual(rows['UAH']['net'], 25)
        self.assertEqual(rows['USD']['gross'], 25)
        self.assertEqual(rows['USD']['payers'], 1)
        self.assertIsNone(rows['USD']['net'])

    def test_provider_modified_is_not_a_refund_receipt(self):
        from subscriptions.models import Payment
        from dashboard.activity import business_report
        now = timezone.now()
        Payment.objects.create(user=self.user, amount=10, currency='USD', status='refunded',
            paid_at=now-timedelta(days=2), provider_modified_at=now-timedelta(hours=1))
        report = business_report(now=now)
        self.assertEqual(report['refunds_unknown_date'], 1)
        self.assertIsNone(report['cash'][0]['net'])

    def test_install_cohort_is_people_and_only_mature_24h_windows(self):
        from miniapp.models import AcquisitionSession, FunnelEvent
        from dashboard.activity import acquisition_report
        now = timezone.now()
        session = AcquisitionSession.objects.create(user=self.user,expires_at=now+timedelta(days=1))
        for i,(name,hours) in enumerate([('payment_success',48),('install_education_view',47),('standalone_launch',46),('first_transaction_confirmed',45)]):
            event = FunnelEvent.objects.create(acquisition_session=session,event_name=name,idempotency_key=str(i),source='server',payload_hash='test')
            FunnelEvent.objects.filter(pk=event.pk).update(recorded_at=now-timedelta(hours=hours))
        report = acquisition_report(now=now)
        self.assertEqual(report['mature_paid_people'],1)
        self.assertEqual(report['standalone_24h'],1)
        self.assertEqual(report['first_action_24h'],1)

    def test_analytics_template_shows_unknown_and_mature_denominators(self):
        from django.template.loader import render_to_string
        from dashboard.activity import summary
        html = render_to_string('dashboard/analytics.html', {'activity':summary(use_cache=False)})
        self.assertIn('Збір історії', html)
        self.assertIn('D30',html)
        self.assertIn('Невідомо',html)
        self.assertNotIn('raw_payload',html)

    def test_telemetry_rejects_arbitrary_content(self):
        from dashboard.activity import record_activity, ingest_ai_usage
        with self.assertRaises(ValueError):
            record_activity(self.user, feature='private bank account')
        with self.assertRaises(ValueError):
            ingest_ai_usage(event_key='x', channel='raw text', tariff='solo', provider='synthetic', cost=Decimal('-1'))

    def test_public_shell_is_not_an_activity_outage(self):
        from dashboard.models import ActivityDay
        with self.assertNoLogs('dashboard.activity', level='WARNING'):
            self.assertEqual(self.client.get('/app/').status_code, 200)
        self.assertFalse(ActivityDay.objects.exists())

    def test_activity_storage_failure_still_warns_without_breaking_shell(self):
        from unittest.mock import patch
        with patch('miniapp.auth.get_session_user', return_value=self.user), \
                patch('dashboard.activity.record_activity', side_effect=RuntimeError('storage')), \
                self.assertLogs('dashboard.activity', level='WARNING') as logs:
            self.assertEqual(self.client.get('/app/').status_code, 200)
        self.assertIn('Activity collection unavailable', logs.output[0])

    def test_js_error_counter_requires_login_csrf_and_empty_body(self):
        from django.test import Client, override_settings
        from unittest.mock import patch
        uri = '/app/api/telemetry/js-error'
        browser = Client(enforce_csrf_checks=True)
        page = browser.get('/app/')
        self.assertContains(page, uri)
        with patch('common.monitor_metrics.record_js_error') as record:
            def report(payload=b''):
                return browser.post(uri, payload, content_type='text/plain',
                                    HTTP_X_CSRFTOKEN=browser.cookies['csrftoken'].value)
            self.assertEqual(report().status_code, 401)
            with override_settings(DEBUG=True, MINIAPP_DEV_TG_USER_ID=self.user.tg_user_id):
                self.assertEqual(browser.post('/app/api/auth/dev', HTTP_X_CSRFTOKEN=browser.cookies['csrftoken'].value).status_code, 200)
            self.assertEqual(browser.post(uri, b'', content_type='text/plain').status_code, 403)
            self.assertEqual(report(b'private').status_code, 400)
            record.assert_not_called()
            initial = dict(browser.session)
            self.assertEqual(report().status_code, 204)
            self.assertEqual(report().status_code, 204)
            record.assert_called_once_with()
            self.assertEqual(set(browser.session.keys()), set(initial), 'Telemetry must not rewrite the draft session')

    def test_real_login_and_routed_reads_collect_visits_not_useful_actions(self):
        from django.test import override_settings
        from dashboard.models import ActivityDay
        from dashboard.activity import retention_report
        with override_settings(DEBUG=True, MINIAPP_DEV_TG_USER_ID=self.user.tg_user_id):
            self.assertEqual(self.client.post('/app/api/auth/dev').status_code, 200)
        self.assertEqual(self.client.get('/app/').status_code, 200)
        self.assertTrue(ActivityDay.objects.filter(user=self.user, feature='open').exists())
        from dashboard.activity import record_activity
        record_activity(self.user, feature='accounts', at=timezone.now()-timedelta(days=7))
        self.assertEqual(retention_report()[1]['denominator'], 0)

    def test_canary_marker_excluded_even_when_test_flag_is_false(self):
        from users.models import UserAdminState
        from dashboard.activity import record_activity
        UserAdminState.objects.create(telegram_user=self.user, is_production_canary=True, is_test_user=False)
        self.assertFalse(record_activity(self.user))

    def test_ai_call_signal_is_private_and_unknown_cost(self):
        from dashboard.activity import record_ai_call, ai_report
        record_ai_call(self.user, channel='text', event_key='real-call-1')
        record_ai_call(self.user, channel='text', event_key='real-call-1')
        row = ai_report()[0]
        self.assertEqual(row['calls'], 1)
        self.assertEqual(row['provider'], 'unknown')
        self.assertIsNone(row['cost'])

    def test_ai_endpoint_records_actual_invocation_even_on_provider_failure(self):
        from unittest.mock import patch
        from miniapp.views import ai_text_parse
        from miniapp.views import MiniAppAiTextError
        from dashboard.models import AIUsage
        request = RequestFactory().post('/app/api/ai-text/parse', data='{"text":"private input"}', content_type='application/json')
        with patch('miniapp.views._authorized_write_user_or_blocked', return_value=(self.user, {})), patch('miniapp.views._recognition_capture'), patch('miniapp.views._recognition_update'), patch('miniapp.views.request_ai_text_parse', side_effect=MiniAppAiTextError('unavailable')):
            self.assertGreaterEqual(ai_text_parse(request).status_code, 400)
        self.assertEqual(AIUsage.objects.filter(channel='text', cost__isnull=True).count(), 1)

    def test_collection_rejects_revoked_sessions_canary_and_nonproduct_routes(self):
        from dashboard.activity import ActivityMiddleware
        from dashboard.models import ActivityDay
        from django.http import HttpResponse
        from django.urls import resolve
        from miniapp.auth import SESSION_AUTH_MODE_KEY, SESSION_USER_ID_KEY
        for path, mode in [('/app/', 'browser'), ('/app/', 'production_canary'), ('/app/manifest.webmanifest', 'dev')]:
            request = RequestFactory().get(path)
            request.resolver_match = resolve(path)
            request.session = {SESSION_USER_ID_KEY: self.user.tg_user_id, SESSION_AUTH_MODE_KEY: mode}
            self.assertEqual(ActivityMiddleware(lambda req: HttpResponse())(request).status_code, 200)
        self.assertFalse(ActivityDay.objects.exists())
