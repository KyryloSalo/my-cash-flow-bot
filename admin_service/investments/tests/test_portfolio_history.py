import unittest
from unittest.mock import patch
from investments import portfolio_history
from investments.portfolio_history import historical_portfolio


class HistoryTests(unittest.TestCase):
    @staticmethod
    def binance_projection(currency):
        return {
            'accounts': [{'id': 'a', 'cash_mode': 'incomplete'}],
            'instruments': [{'id': 'i', 'listings': [
                {'exchange': 'binance', 'ticker': 'BTCUSDT', 'currency': currency},
            ]}],
            'events': [dict(id='b', kind='buy', account_id='a', instrument_id='i',
                            trade_date='2026-01-02', quantity='2', price='10', currency=currency)],
            'rates': {},
        }

    @staticmethod
    def binance_closes(provider, symbol):
        day = '2026-01-02'
        if (provider, symbol) == ('binance', 'BTCUSDT'):
            return {day: {'price': '12', 'currency': None, 'source': 'binance_daily_close'}}
        if (provider, symbol) == ('yahoo', 'USDT-USD'):
            return {day: {'price': '0.98', 'currency': 'USD', 'source': 'yahoo_daily_close'}}
        raise AssertionError((provider, symbol))

    def test_mislabeled_binance_pair_never_values_a_usd_position(self):
        with patch('investments.binance.resolve_symbol', return_value=dict(
            symbol='BTCUSDT', base_asset='BTC', quote_asset='USDT',
        )):
            result = historical_portfolio(self.binance_projection('USD'), start='2026-01-02',
                                          today='2026-01-02', history_loader=self.binance_closes)
        position = result['points'][0]['positions'][0]
        self.assertIsNone(position['market_value_usd'])
        self.assertIsNone(position['price'])

    def test_verified_binance_quote_is_converted_at_dated_fx_not_at_parity(self):
        with patch('investments.binance.resolve_symbol', return_value=dict(
            symbol='BTCUSDT', base_asset='BTC', quote_asset='USDT',
        )) as resolver:
            result = historical_portfolio(self.binance_projection('USDT'), start='2026-01-02',
                                          today='2026-01-02', history_loader=self.binance_closes)
        resolver.assert_called_once_with('BTCUSDT')
        position = result['points'][0]['positions'][0]
        self.assertEqual(position['market_value_usd'], '23.52')
        self.assertEqual(position['display_fx']['source'], 'yahoo_daily_close')

    def test_replay_does_not_repeat_unchanged_trade_or_cash_cutoffs(self):
        projection = {
            'accounts': [{'id': 'a', 'cash_mode': 'complete'}],
            'instruments': [], 'rates': {},
            'events': [
                dict(id='b', kind='buy', account_id='a', instrument_id='i',
                     trade_date='2026-01-02', quantity='2', price='10', currency='USD',
                     fees=[dict(currency='USD', amount='1', paid_date='2026-01-05')]),
                dict(id='d', kind='deposit', account_id='a', trade_date='2026-01-01',
                     amount='50', currency='USD'),
            ],
        }
        with patch.object(portfolio_history, 'replay', wraps=portfolio_history.replay) as replay, \
             patch.object(portfolio_history, 'assessed_cash', wraps=portfolio_history.assessed_cash) as cash:
            points = historical_portfolio(projection, start='2026-01-01', today='2026-01-07',
                                          history_loader=lambda *_: {})['points']
        self.assertEqual([p['cash_total_usd'] for p in points],
                         ['50.00', '30.00', '30.00', '30.00', '29.00', '29.00', '29.00'])
        self.assertEqual([len(p['positions']) for p in points], [0, 1, 1, 1, 1, 1, 1])
        self.assertEqual(replay.call_count, 2, 'One full audit and one earlier trade cutoff')
        self.assertEqual(cash.call_count, 3, 'Deposit, purchase and delayed fee each change the cash cutoff')

    def test_replays_quantity_by_date_and_keeps_unknown_cash_partial(self):
        projection = {'accounts': [{'id': 'a', 'cash_mode': 'incomplete'}],
                      'instruments': [{'id': 'i', 'listings': [{'exchange': 'yahoo', 'ticker': 'AAPL', 'currency': 'USD'}]}],
                      'events': [{'id': 'b', 'kind': 'buy', 'account_id': 'a', 'instrument_id': 'i', 'trade_date': '2026-01-02', 'quantity': '2', 'price': '10', 'currency': 'USD', 'fees': []}], 'rates': {}}
        def history(provider, symbol):
            return {'2026-01-01': {'price': '11', 'as_of': '2026-01-01T21:00:00+00:00', 'currency': 'USD'},
                    '2026-01-02': {'price': '12', 'as_of': '2026-01-02T21:00:00+00:00', 'currency': 'USD'}}
        out = historical_portfolio(projection, today='2026-01-02', start='2026-01-01', history_loader=history)
        self.assertEqual(out['points'][0]['assets_total_usd'], '0.00')
        last = out['points'][-1]
        self.assertEqual(last['assets_total_usd'], '24.00')
        self.assertIsNone(last['total_usd'])
        self.assertEqual(last['positions'][0]['quantity'], '2')
        self.assertTrue(last['partial'])

    def test_missing_history_never_uses_acquisition_price(self):
        projection = {'accounts': [{'id': 'a', 'cash_mode': 'complete'}], 'instruments': [], 'events': [{'id': 'b', 'kind': 'buy', 'account_id': 'a', 'instrument_id': 'i', 'trade_date': '2026-01-02', 'quantity': '2', 'price': '10', 'currency': 'USD', 'fees': []}], 'rates': {}}
        # Partial cash mode permits the deliberately isolated purchase fixture.
        projection['accounts'][0]['cash_mode'] = 'incomplete'
        out = historical_portfolio(projection, today='2026-01-02', start='2026-01-02', history_loader=lambda *args: {})
        self.assertIsNone(out['points'][0]['total_usd'])
        self.assertIsNone(out['points'][0]['positions'][0]['market_value_usd'])
