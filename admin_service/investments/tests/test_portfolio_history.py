import unittest
from unittest.mock import patch
from investments import portfolio_history
from investments.portfolio_history import historical_portfolio


class IncrementalHistoryTests(unittest.TestCase):
    def test_every_daily_field_matches_prefix_replay_bytes(self):
        import json
        from copy import deepcopy
        from datetime import date, timedelta
        from decimal import localcontext
        from investments.engine import replay
        def event(identifier, kind, day, **fields):
            return dict(id=identifier, kind=kind, trade_date=day, account_id='a',
                        currency='USD', sequence=fields.pop('sequence', 1), **fields)
        events = [
            event('opening', 'opening_position', '2025-12-31', instrument_id='i',
                  acquired_date='2025-12-01', quantity='7.1234567890123456789', cost_known=False),
            event('buy', 'buy', '2026-01-02', instrument_id='i', quantity='3.7', price='13.17',
                  fees=[dict(currency='EUR', amount='0.19', category='broker', paid_date='2026-01-01')]),
            event('sell', 'sell', '2026-01-02', sequence=2, instrument_id='i', quantity='1.2', price='15'),
            event('split', 'split', '2026-01-03', instrument_id='i', ratio='3'),
            event('transfer', 'position_transfer', '2026-01-04', instrument_id='i', quantity='2.3', destination_account_id='archived'),
            event('reverse', 'reverse_split', '2026-01-05', instrument_id='i', ratio='0.333333333333333333'),
            event('unsupported', 'unsupported_corporate_action', '2026-01-06'),
            event('fx', 'fx', '2026-01-07', amount='2', to_currency='EUR', to_amount='1.8'),
            event('cash', 'cash_transfer', '2026-01-08', amount='3', destination_account_id='archived'),
            event('future', 'buy', '2026-02-01', instrument_id='i', quantity='1', price='18',
                  fees=[dict(currency='USD', amount='0.1', paid_date='2026-01-09')]),
        ]
        projection = dict(accounts=[dict(id='a', cash_mode='partial'),
                                    dict(id='archived', cash_mode='partial', archived=True)],
                          instruments=[dict(id='i', listings=[dict(exchange='yahoo', ticker='SYN', currency='USD')])],
                          events=list(reversed(events)), rates={})
        before = deepcopy(projection)
        bars = {(date(2025, 12, 30) + timedelta(days=i)).isoformat():
                dict(price='19.1234', currency='USD', as_of='synthetic', source='synthetic') for i in range(14)}
        def loader(provider, symbol):
            return bars if symbol == 'SYN' else {}  # Missing historical FX stays explicit.
        def reference(events, rates, days, *, cash_modes):
            for day in days:
                yield replay([r for r in events if r['trade_date'] <= day], rates,
                             cash_modes=cash_modes, include_audit=False)['positions']
        for start in ['2025-12-30', '2026-01-04']:
            with self.subTest(start=start), localcontext() as context:
                context.prec = 9  # Engine must restore its own precision for each cut.
                actual = historical_portfolio(projection, start=start, today='2026-01-13', history_loader=loader)
                with patch.object(portfolio_history, 'daily_position_snapshots', reference):
                    expected = historical_portfolio(projection, start=start, today='2026-01-13', history_loader=loader)
                self.assertEqual(json.dumps(actual, separators=(',', ':')), json.dumps(expected, separators=(',', ':')))
        self.assertEqual(projection, before)

    def test_daily_history_processes_each_event_at_most_twice(self):
        from investments.engine import _Replay
        from datetime import date, timedelta
        events = [dict(id=str(i), kind='buy', account_id='a', instrument_id='i',
                       trade_date=(date(2026, 1, 1) + timedelta(days=i)).isoformat(),
                       quantity='1', price='10', currency='USD') for i in range(40)]
        projection = dict(accounts=[dict(id='a', cash_mode='partial')], instruments=[], rates={}, events=events)
        processed = []
        original = _Replay.process
        def process(state, row):
            processed.append(row['id'])
            return original(state, row)
        with patch.object(_Replay, 'process', process):
            historical_portfolio(projection, start='2026-01-01', today='2026-02-15', history_loader=lambda *_: {})
        self.assertLessEqual(len(processed), 2 * len(events))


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
        self.assertEqual(replay.call_count, 1, 'One full cash/audit replay; position cuts are incremental')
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
