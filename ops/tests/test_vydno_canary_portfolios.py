"""Portable planner tests: prices here are explicitly unit-test observations, not acceptance evidence."""
import importlib.util
import sys
import unittest
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

MODULE = Path(__file__).resolve().parents[1] / 'vydno_canary_portfolios.py'


def load():
    spec = importlib.util.spec_from_file_location('canary_seed', MODULE)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


class CanaryPlannerTests(unittest.TestCase):
    def observations(self, m, today):
        feed = {}
        for index, (symbol, kind) in enumerate(m.SYMBOLS):
            history = {}
            for offset in range(730):
                day = today - timedelta(days=730-offset)
                history[day.isoformat()] = {'price': str(100 + index*5 + offset % 31),
                    'currency': 'USD', 'source': 'yahoo_daily_close',
                    'as_of': day.isoformat()+'T14:30:00+00:00'}
            feed[symbol] = history
        return feed

    def test_two_deterministic_separate_solvent_portfolios(self):
        self.assertTrue(MODULE.exists(), 'Missing deterministic canary planner')
        m = load()
        today = date(2026, 12, 9)
        feed = self.observations(m, today)
        plans = m.build_portfolios(today, feed)
        self.assertEqual(plans, m.build_portfolios(today, feed))
        self.assertEqual(len(plans), 2)
        self.assertNotEqual(plans[0]['events'], plans[1]['events'])
        all_ids = set()
        for plan in plans:
            self.assertEqual(len(plan['events']), 400)
            # Opening cash is sequence zero on the first trade date.
            self.assertTrue(all(e['sequence'] > 0 for e in plan['events']))
            self.assertFalse(all_ids.intersection(e['id'] for e in plan['events']))
            all_ids.update(e['id'] for e in plan['events'])
            self.assertGreater(plan['recent_buys'], 2*plan['older_buys'])
            cash = Decimal(plan['opening_cash'])
            holdings = {}
            for row in plan['events']:
                symbol = row['instrument_id']
                quantity = Decimal(row['quantity'])
                signed = quantity if row['kind'] == 'buy' else -quantity
                holdings[symbol] = holdings.get(symbol, Decimal(0)) + signed
                cash -= signed * Decimal(row['price'])
                self.assertGreaterEqual(cash, 0)
                self.assertGreaterEqual(holdings[symbol], 0)
                close = feed[symbol][row['trade_date']]
                self.assertEqual(row['price'], close['price'])
                self.assertEqual(row['close_as_of'], close['as_of'])
            total = cash + sum(q*Decimal(feed[s][max(feed[s])]['price']) for s,q in holdings.items())
            self.assertLess(abs(total-Decimal('120000')), Decimal('.01'))

    def test_provider_evidence_fail_closed(self):
        m, today = load(), date(2026, 12, 9)
        for field, bad in [('currency', 'USDT'), ('source', 'invented_fixture'),
                           ('price', 'NaN'), ('price', '0'), ('price', '-2'),
                           ('as_of', '2026-12-08T14:30:00')]:
            with self.subTest(field=field, bad=bad):
                feed = self.observations(m, today)
                feed['AAPL'][max(feed['AAPL'])][field] = bad
                with self.assertRaisesRegex(ValueError, 'Unverified USD close'):
                    m.build_portfolios(today, feed)

    def test_missing_or_stale_history_is_not_replaced_with_fake_prices(self):
        m, today = load(), date(2026, 12, 9)
        for defect in ('missing', 'stale', 'short'):
            with self.subTest(defect=defect):
                feed = self.observations(m, today)
                if defect == 'missing':
                    del feed['BTC-USD']
                else:
                    feed['BTC-USD'] = {d:q for d,q in feed['BTC-USD'].items()
                        if (date.fromisoformat(d) < today-timedelta(days=7) if defect=='stale'
                            else date.fromisoformat(d) >= today-timedelta(days=300))}
                with self.assertRaisesRegex(ValueError, 'Missing complete two-year history'):
                    m.build_portfolios(today, feed)

    def test_leap_year_offset_clamps_to_february_28(self):
        self.assertEqual(load().years_before(date(2024, 2, 29), 2), date(2022, 2, 28))


if __name__ == '__main__':
    unittest.main()
