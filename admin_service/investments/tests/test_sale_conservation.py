"""Frozen market regression: a sale exchanges a holding for retained broker cash."""
import unittest
from unittest.mock import patch
from investments.portfolio_history import historical_portfolio
from investments.portfolio_usd import usd_overlay
from investments.engine import replay


def fixture(currency='USD', fees=None):
    events = [dict(id='buy', kind='buy', account_id='a', instrument_id='i', trade_date='2026-01-01', quantity='10', price='10', currency=currency, fees=[]),
              dict(id='sell', kind='sell', account_id='a', instrument_id='i', trade_date='2026-01-02', quantity='5', price='10', currency=currency, fees=fees or [])]
    return dict(accounts=[dict(id='a', cash_mode='incomplete')], instruments=[dict(id='i', listings=[dict(exchange='yahoo', ticker=f'TEST-{currency}', currency=currency)])], events=events, rates={})


def history(provider, symbol):
    price = {'EURUSD=X': '1.2', 'USDT-USD': '.998'}.get(symbol, '10')
    currency = symbol.split('-', 1)[1] if symbol.startswith('TEST-') else 'USD'
    return {d: dict(price=price, currency=currency, as_of=d, source='frozen_test') for d in ('2026-01-01', '2026-01-02')}


class SaleConservationTests(unittest.TestCase):
    def test_unknown_opening_cash_does_not_erase_sale_receipts_or_claim_full_balance(self):
        source = fixture()
        out = historical_portfolio(source, start='2026-01-01', today='2026-01-02', history_loader=history)
        before, after = out['points']
        self.assertEqual(before['assessed_total_usd'], '100.00')
        self.assertEqual(after['assessed_total_usd'], before['assessed_total_usd'])
        self.assertEqual(after['cash_total_usd'], '50.00')
        self.assertIsNone(after['total_usd'])
        self.assertTrue(after['partial'])
        self.assertEqual(source['events'][0]['price'], '10')

    def test_current_and_history_agree_with_real_nonparity_usdt_and_no_double_count(self):
        source = fixture('USDT')
        ledger = replay(source['events'], {}, cash_modes={'a':'partial'})
        source.update(cash=ledger['cash'], replay=ledger, valuations=[dict(currency='USDT', market_value='50')])
        with patch('investments.portfolio_usd.display_rates', return_value={'USDT': {'rate': '.998'}}):
            current = usd_overlay(source)
        past = historical_portfolio(source, start='2026-01-01', today='2026-01-02', history_loader=history)
        self.assertEqual(current['total_usd'], '99.80')
        self.assertEqual(current['cash_total_usd'], '49.90')
        self.assertEqual(past['points'][-1]['assessed_total_usd'], current['total_usd'])
        self.assertTrue(current['portfolio_partial'])

    def test_sale_fee_is_real_value_reduction_not_smoothed_away(self):
        source = fixture('EUR', [dict(currency='EUR', amount='1')])
        points = historical_portfolio(source, start='2026-01-01', today='2026-01-02', history_loader=history)['points']
        self.assertEqual(points[0]['assessed_total_usd'], '120.00')
        self.assertEqual(points[1]['assessed_total_usd'], '118.80')

    def test_complete_opening_balance_purchase_and_sale_conserve_full_total(self):
        source = fixture()
        source['accounts'][0].update(cash_mode='complete', opening_cash=[dict(trade_date='2025-12-31', currency='USD', amount='150')])
        points = historical_portfolio(source, start='2026-01-01', today='2026-01-02', history_loader=history)['points']
        self.assertEqual([p['total_usd'] for p in points], ['150.00', '150.00'])
        self.assertEqual([p['cash_total_usd'] for p in points], ['50.00', '100.00'])

    def test_receipts_spent_again_are_not_counted_twice_and_unknown_debit_is_not_negative_cash(self):
        from investments.portfolio_cash import assessed_cash
        source = fixture()
        source['events'].append(dict(id='reinvest', kind='buy', account_id='a', instrument_id='i', trade_date='2026-01-03', quantity='2', price='10', currency='USD', fees=[]))
        ledger = replay(source['events'], {}, cash_modes={'a':'partial'})
        self.assertEqual(ledger['cash']['a']['USD'], '-70')
        self.assertEqual(assessed_cash(ledger, source['accounts'])['a']['USD'], '30')

    def test_missing_cash_fx_is_gap_not_zero_and_zero_serializes_without_exponent(self):
        source = fixture('USDT')
        def no_fx(provider, symbol):
            return {} if symbol == 'USDT-USD' else history(provider, symbol)
        points = historical_portfolio(source, start='2026-01-01', today='2026-01-02', history_loader=no_fx)['points']
        self.assertEqual(points[0]['cash_valuations'][0]['market_value_usd'], '0')
        self.assertIsNone(points[1]['cash_valuations'][0]['market_value_usd'])
        self.assertIn('missing_cash_fx', [g['reason'] for g in points[1]['gaps']])

    def test_internal_transfer_conserves_total_and_withdrawal_reduces_value(self):
        source = dict(accounts=[dict(id='a',cash_mode='complete',opening_cash=[dict(date='2025-12-31',currency='USD',amount='100')]),dict(id='b',cash_mode='complete')], instruments=[], rates={}, events=[dict(id='t',kind='cash_transfer',account_id='a',destination_account_id='b',currency='USD',amount='40',trade_date='2026-01-01',fees=[]),dict(id='w',kind='withdrawal',account_id='b',currency='USD',amount='10',trade_date='2026-01-02',fees=[])])
        points = historical_portfolio(source,start='2026-01-01',today='2026-01-02',history_loader=history)['points']
        self.assertEqual([p['total_usd'] for p in points],['100.00','90.00'])

    def test_fx_destination_without_any_holding_is_valued_not_dropped(self):
        source = dict(accounts=[dict(id='a',cash_mode='complete',opening_cash=[dict(date='2025-12-31',currency='USD',amount='120')])],instruments=[],rates={},events=[dict(id='fx',kind='fx',account_id='a',currency='USD',amount='120',to_currency='EUR',to_amount='100',trade_date='2026-01-01',fees=[])])
        point = historical_portfolio(source,start='2026-01-01',today='2026-01-01',history_loader=history)['points'][0]
        self.assertEqual(point['total_usd'],'120.00')
