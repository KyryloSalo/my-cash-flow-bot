from datetime import date
from decimal import Decimal
from unittest import TestCase

from investments.dashboard_periods import dashboard_periods, period_start
from investments.engine import replay
from investments.tests.test_engine import trade


class DashboardPeriodsTests(TestCase):
    def test_private_custom_basis_uses_end_of_range_not_current_or_paged_lots(self):
        from investments.paging import page_state
        from investments.money import DomainError
        events = [trade('old', 'buy', '2026-03-20', '6', '85'),
                  trade('new', 'buy', '2026-03-26', '2', '120', '4'),
                  trade('sale', 'sell', '2026-03-30', '2', '125'),
                  trade('later', 'sell', '2026-03-31', '6', '125')]
        state = {'events': events, 'instruments': [], 'replay': replay(events, {})}
        state['dashboard_periods'] = dashboard_periods(state, '2026-03-31', private_dates=True)
        query = {'pnl_from': '2026-03-24', 'pnl_to': '2026-03-30', 'page_size': '1', 'kind': 'deposit'}
        result = page_state(state, query, private_dates=True)
        self.assertEqual(result['events'], [])
        self.assertEqual(result['replay']['lots'], [])
        self.assertIn('custom', result['dashboard_periods']['windows'])
        period = result['dashboard_periods']['windows']['custom']
        self.assertEqual((period['start'], period['end']), ('2026-03-24', '2026-03-30'))
        row = period['positions']['broker-a|security-1|USD']
        self.assertEqual(Decimal(row['opening_quantity']), Decimal('4'))
        self.assertEqual(Decimal(row['quantity']), Decimal('6'))
        self.assertEqual(Decimal(row['new_cost']), Decimal('244'))
        self.assertNotIn('custom', state['dashboard_periods']['windows'])
        self.assertNotIn('custom', page_state(state, query)['dashboard_periods']['windows'])
        for end in ('', '2026-03-23', '9999-12-31'):
            with self.assertRaises(DomainError):
                page_state(state, dict(query, pnl_to=end), private_dates=True)

    def test_ordinary_portfolio_keeps_its_original_windows(self):
        result = dashboard_periods({'replay': {'lots': []}}, '2026-01-01')
        self.assertEqual(set(result['windows']), {'1', '7', '30', '90'})

    def test_private_week_counts_today_and_six_previous_dates_without_changing_legacy(self):
        result=dashboard_periods({'replay': {'lots': []}}, '2026-01-01', private_dates=True)['windows']
        self.assertEqual(result['7_calendar']['start'], '2025-12-26')
        self.assertEqual(result['7']['start'], '2025-12-25')

    def test_year_window_clamps_leap_day_and_keeps_remaining_lot_basis(self):
        lot = {'account_id': 'a', 'instrument_id': 'i', 'currency': 'USD', 'acquired_date': '2023-03-01',
               'quantity': '1', 'cost_currency': '20', 'fee_costs': {}}
        window = dashboard_periods({'replay': {'lots': [lot]}}, '2024-02-29', private_dates=True)['windows']['365']
        self.assertEqual(window['start'], '2023-02-28')
        self.assertEqual(window['positions']['a|i|USD'], {'opening_quantity': '0', 'new_cost': '20'})

    def test_calendar_months_clamp_at_month_end(self):
        self.assertEqual(period_start(date(2024, 3, 31), 0, 1), date(2024, 2, 29))
        self.assertEqual(period_start(date(2026, 1, 31), 0, 3), date(2025, 10, 31))

    def test_partial_fifo_sale_leaves_only_remaining_old_and_new_lots(self):
        events = [trade('old', 'buy', '2026-03-20', '6', '85'),
                  trade('new', 'buy', '2026-03-26', '2', '120', '4'),
                  trade('sale', 'sell', '2026-03-30', '2', '125')]
        state = {'events': events, 'replay': replay(events, {})}
        week = dashboard_periods(state, '2026-03-31')['windows']['7']
        self.assertEqual(week['start'], '2026-03-24')
        remaining = week['positions']['broker-a|security-1|USD']
        self.assertEqual(Decimal(remaining['opening_quantity']), Decimal('4'))
        self.assertEqual(Decimal(remaining['new_cost']), Decimal('244'))

    def test_new_lot_missing_native_cost_not_treated_as_zero(self):
        lot = {'account_id': 'a', 'instrument_id': 'i', 'currency': 'USD', 'acquired_date': '2026-03-28',
               'quantity': '1', 'cost_currency': '20', 'fee_costs': {'EUR': '1'}}
        result = dashboard_periods({'replay': {'lots': [lot]}}, '2026-03-31')['windows']['7']['positions']['a|i|USD']
        self.assertIsNone(result['new_cost'])
