from django.test import SimpleTestCase
from dashboard.funnel import build_stage_rows, build_pwa_funnel_report_from_rows


class SequentialFunnelTests(SimpleTestCase):
    def test_orphan_click_does_not_inflate_conversion(self):
        rows = build_stage_rows(cohort_session_ids={'a', 'b'}, stage_session_ids={
            'landing_view': {'a'}, 'landing_primary_cta_click': {'a', 'b'}})
        self.assertEqual(rows[1]['value'], 1)
        self.assertEqual(rows[-1]['previous_percent'], 0.0)
        self.assertEqual(rows[0]['overall_percent'], 100.0)

    def test_direct_sessions_are_not_landing_conversions(self):
        report = build_pwa_funnel_report_from_rows(session_rows=[{'id': 'a'}, {'id': 'b'}], event_rows=[
            {'acquisition_session_id': 'a', 'event_name': 'auth_success', 'recorded_at': 1},
            {'acquisition_session_id': 'a', 'event_name': 'auth_success', 'recorded_at': 2},
            {'acquisition_session_id': 'b', 'event_name': 'landing_view', 'recorded_at': 1},
            {'acquisition_session_id': 'b', 'event_name': 'auth_success', 'recorded_at': 2},
        ], include_test_users=False, excluded_telegram_ids=set())
        self.assertEqual(report['direct_auth_sessions'], 1)
        self.assertEqual([r['value'] for r in report['stages']], [1, 0, 0])
        self.assertIsNone(report['stages'][-1]['previous_percent'])

    def test_reversed_timestamp_is_not_conversion(self):
        report = build_pwa_funnel_report_from_rows(session_rows=[{'id': 'a'}], event_rows=[
            {'acquisition_session_id': 'a', 'event_name': 'landing_view', 'recorded_at': 2},
            {'acquisition_session_id': 'a', 'event_name': 'landing_primary_cta_click', 'recorded_at': 1},
        ], include_test_users=False, excluded_telegram_ids=set())
        self.assertEqual(report['stages'][1]['value'], 0)
