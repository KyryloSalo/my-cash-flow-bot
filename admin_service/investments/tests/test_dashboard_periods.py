from datetime import date
from decimal import Decimal
from unittest import TestCase

from investments.dashboard_periods import dashboard_periods, period_start
from investments.engine import replay
from investments.tests.test_engine import trade


class DashboardPeriodsTests(TestCase):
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
