"""Cash ordering and settlement regressions (no database or live quotes)."""
import unittest
from itertools import permutations
from decimal import Decimal
from investments.engine import replay
from investments.portfolio_cash import assessed_cash
from investments.portfolio_history import historical_portfolio
from investments.tests.test_sale_conservation import fixture, history


class CashHistoryEdges(unittest.TestCase):
    def test_ambiguous_receipts_never_resurrect_spent_cash(self):
        rows = [dict(id='d', kind='deposit', account_id='a', currency='USD', amount='100', trade_date='2026-01-01'),
                dict(id='w', kind='withdrawal', account_id='a', currency='USD', amount='100', trade_date='2026-01-01')]
        for order in permutations(rows):
            ledger = replay(list(order), {}, cash_modes={'a': 'partial'})
            self.assertEqual(Decimal(assessed_cash(ledger, [dict(id='a')])['a']['USD']), 0)

    def test_proven_withdrawal_before_deposit_retains_receipt(self):
        rows = [dict(id='w', kind='withdrawal', account_id='a', currency='USD', amount='100', trade_date='2026-01-01', sequence=1),
                dict(id='d', kind='deposit', account_id='a', currency='USD', amount='100', trade_date='2026-01-01', sequence=2)]
        for order in permutations(rows):
            ledger = replay(list(order), {}, cash_modes={'a': 'partial'})
            self.assertEqual([m['sequence'] for m in ledger['cash_movements']], [1, 2])
            self.assertEqual(Decimal(assessed_cash(ledger, [dict(id='a')])['a']['USD']), 100)

    def test_mixed_order_evidence_remains_conservative(self):
        rows = [dict(id='w', kind='withdrawal', account_id='a', currency='USD', amount='100', trade_date='2026-01-01', sequence=1),
                dict(id='d', kind='deposit', account_id='a', currency='USD', amount='100', trade_date='2026-01-01')]
        for order in permutations(rows):
            ledger = replay(list(order), {}, cash_modes={'a': 'partial'})
            self.assertEqual(Decimal(assessed_cash(ledger, [dict(id='a')])['a']['USD']), 0)

    def test_transfer_cycle_does_not_invent_retained_cash(self):
        rows = [dict(id='ab', kind='cash_transfer', account_id='a', destination_account_id='b', currency='USD', amount='100', trade_date='2026-01-01'),
                dict(id='ba', kind='cash_transfer', account_id='b', destination_account_id='a', currency='USD', amount='100', trade_date='2026-01-01')]
        for order in permutations(rows):
            ledger = replay(list(order), {}, cash_modes={'a': 'partial', 'b': 'partial'})
            values = assessed_cash(ledger, [dict(id='a'), dict(id='b')])
            self.assertEqual(sum(Decimal(v['USD']) for v in values.values()), 0)

    def test_fee_paid_after_sale_is_not_debited_on_trade_date(self):
        source = fixture(fees=[dict(currency='USD', amount='2', paid_date='2026-01-03')])
        points = historical_portfolio(source, start='2026-01-02', today='2026-01-03', history_loader=history)['points']
        self.assertEqual([p['cash_total_usd'] for p in points], ['50.00', '48.00'])
        self.assertEqual([p['assessed_total_usd'] for p in points], ['100.00', '98.00'])

    def test_pretrade_fee_is_visible_before_parent_trade(self):
        source = fixture(fees=[dict(currency='USD', amount='2', paid_date='2026-01-01')])
        source['accounts'][0].update(cash_mode='complete', opening_cash=[dict(date='2025-12-31', currency='USD', amount='150')])
        points = historical_portfolio(source, start='2026-01-01', today='2026-01-02', history_loader=history)['points']
        self.assertEqual([p['cash_total_usd'] for p in points], ['48.00', '98.00'])
        self.assertEqual([p['total_usd'] for p in points], ['148.00', '148.00'])
