from datetime import timedelta

from django.db import connection
from django.test import TestCase, override_settings
from django.utils import timezone

from common.test_helpers import ensure_telegram_user_table
from dashboard.funnel import PWA_FUNNEL_STAGES, build_pwa_funnel_report
from miniapp.models import AcquisitionSession, FunnelEvent
from users.models import TelegramUser, UserAdminState


class FunnelScaleTests(TestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        ensure_telegram_user_table()

    @override_settings(ADMIN_TEST_TELEGRAM_IDS=[8941333])
    def test_sql_funnel_bound_and_ordered(self):
        start = timezone.now() - timedelta(seconds=1)
        end = start + timedelta(hours=1)
        real, test, marker = [TelegramUser.objects.create(tg_user_id=pk, created_at=start)
                              for pk in (8941332, 8941333, 8941334)]
        UserAdminState.objects.create(telegram_user=marker, is_production_canary=True)
        sessions = AcquisitionSession.objects.bulk_create([
            AcquisitionSession(expires_at=end, **fields) for fields in [
                {'user': real}, {'user': test}, {'user': marker}, {'canary_owned': True},
                {'automation_status': 'automated'}, *[{} for _ in range(1200)],
            ]
        ])
        def event(session, name, key):
            return FunnelEvent(acquisition_session=session, event_name=name, idempotency_key=key,
                               source='server' if name == 'auth_success' else 'client', payload_hash='synthetic')
        events = [event(sessions[5], 'landing_primary_cta_click', 'orphan')]
        events.extend(event(s, 'landing_view', 'view') for s in sessions if s not in sessions[1:5] + sessions[-1:])
        events.extend(event(s, 'auth_success', 'direct') for s in sessions[1:5] + sessions[-1:])
        events.append(event(sessions[-1], 'auth_success', 'repeat'))
        events.append(event(sessions[6], 'auth_success', 'no-click'))
        events.extend(event(sessions[0], name, name) for name, _ in PWA_FUNNEL_STAGES)
        events.append(event(sessions[5], 'landing_primary_cta_click', 'too-late'))
        FunnelEvent.objects.bulk_create(events)
        FunnelEvent.objects.filter(idempotency_key='too-late').update(recorded_at=end)
        statements = []
        def capture(execute, sql, params, many, context):
            if 'funnel_events' in sql or 'acquisition_sessions' in sql:
                statements.append((sql, len(params or ())))
            return execute(sql, params, many, context)
        with connection.execute_wrapper(capture):
            report = build_pwa_funnel_report(start_at=start, end_at=end, include_test_users=False)
        self.assertTrue(statements)
        self.assertLess(max(n for _, n in statements), 100)
        self.assertLessEqual(len(statements), 3)
        for sql, _ in statements:
            self.assertNotIn('payload_hash', sql)
            self.assertNotIn('idempotency_key', sql)
            self.assertNotIn('partner_offer_snapshot', sql)
            self.assertNotIn('utm_content', sql)
        self.assertEqual(report['cohort_sessions'], 1201)
        self.assertEqual(report['anonymous_unclassified'], 1200)
        self.assertEqual(report['excluded_automation'], 1)
        self.assertEqual(report['excluded_internal'], 3)
        self.assertEqual([row['value'] for row in report['stages']], [1200, 1, 1])
        self.assertEqual(report['stages'][0]['overall_percent'], 100.0)
        self.assertEqual(report['direct_auth_sessions'], 1)
        with_test = build_pwa_funnel_report(start_at=start, end_at=end, include_test_users=True)
        self.assertEqual(with_test['cohort_sessions'], 1202)
        self.assertEqual(with_test['direct_auth_sessions'], 2)
        self.assertEqual(with_test['excluded_internal'], 2)
