from datetime import date, datetime, timezone
from django.test import SimpleTestCase
import os
import unittest


class TradeCloseTests(SimpleTestCase):
    def test_exchange_today_before_and_after_close(self):
        from unittest.mock import MagicMock, patch
        from investments.trade_close import historical_close
        clock = MagicMock(wraps=datetime)
        points = {'2026-12-02': dict(price='779', currency='USD', as_traded=True, source='yahoo_daily_close')}
        series = {'stale': False, 'data': {'exchange': 'LSE', 'zone': 'Europe/London', 'weekday_sessions': True,
                 'session_end': '2026-12-03T16:30:00+00:00', 'points': points}}
        with patch('investments.market_history_cache.cached_series', return_value=series), patch('investments.trade_close.datetime', clock):
            clock.now.return_value = datetime(2026, 12, 3, 15, tzinfo=timezone.utc)
            result = historical_close('yahoo', 'CSPX.L', 'USD', '2026-12-03')
            self.assertEqual((result['status'], result['date']), ('previous', '2026-12-02'))
            clock.now.return_value = datetime(2026, 12, 3, 17, tzinfo=timezone.utc)
            self.assertEqual(historical_close('yahoo', 'CSPX.L', 'USD', '2026-12-03')['status'], 'missing')
            points['2026-12-03'] = dict(points['2026-12-02'], price='780')
            self.assertEqual(historical_close('yahoo', 'CSPX.L', 'USD', '2026-12-03')['price'], '780')
            self.assertEqual(historical_close('yahoo', 'CSPX.L', 'USD', '2026-12-01')['status'], 'missing')

    def test_timeout_and_retry_do_not_change_the_day(self):
        from unittest.mock import patch
        import httpx
        from investments.trade_close import historical_close
        with patch('investments.market_history_cache.cached_series', side_effect=httpx.ReadTimeout('fixture')):
            result = historical_close('yahoo', 'CSPX.L', 'USD', '2026-12-03')
            self.assertEqual((result['status'], result['date'], result['price']), ('retry', '2026-12-03', ''))

    def test_crypto_candle_must_start_on_utc_midnight(self):
        from unittest.mock import patch, MagicMock
        from investments.trade_close import _load
        client = MagicMock()
        client.__enter__.return_value = client
        start = int(datetime(2026, 12, 3, tzinfo=timezone.utc).timestamp()*1000)
        rows = [[start, '1', '1', '1', '123.45', '1', start + 86399999],
                [start + 90000000, '1', '1', '1', '999', '1', start + 176399999]]
        client.get.return_value.json.return_value = rows
        pair = {'symbol': 'BTCUSDT', 'base_asset': 'BTC', 'quote_asset': 'USDT'}
        with patch('investments.trade_close.httpx.Client', return_value=client), patch('investments.binance.resolve_symbol', return_value=pair):
            data = _load('binance', 'BTCUSDT')
            self.assertEqual(list(data['points']), ['2026-12-03'])
            self.assertEqual(data['points']['2026-12-03']['price'], '123.45')

    def test_binance_trade_close_uses_verified_pair_and_only_finished_utc_days(self):
        from unittest.mock import MagicMock, patch
        from investments.trade_close import historical_close

        def load(provider, key, loader, **kwargs):
            return {'stale': False, 'data': loader()}

        client = MagicMock()
        client.__enter__.return_value = client
        clock = MagicMock(wraps=datetime)
        clock.now.return_value = datetime(2026, 12, 4, 0, 0, tzinfo=timezone.utc)
        start = int(datetime(2026, 12, 3, tzinfo=timezone.utc).timestamp() * 1000)
        client.get.return_value.json.return_value = [
            [start, '1', '1', '1', '123.45', '1', start + 86399999],
            [start + 86400000, '1', '1', '1', '999', '1', start + 172799999],
        ]
        pair = {'symbol': 'BTCUSDT', 'base_asset': 'BTC', 'quote_asset': 'USDT'}
        with (
            patch('investments.trade_close.datetime', clock),
            patch('investments.market_history_cache.cached_series', side_effect=load),
            patch('investments.trade_close.httpx.Client', return_value=client),
            patch('investments.binance.resolve_symbol', return_value=pair),
        ):
            exact = historical_close('binance', 'BTCUSDT', 'USDT', '2026-12-03')
            self.assertEqual(exact, {'status': 'exact', 'date': '2026-12-03', 'price': '123.45',
                                     'currency': 'USDT', 'source': 'binance_daily_close', 'symbol': 'BTCUSDT'})
            today = historical_close('binance', 'BTCUSDT', 'USDT', '2026-12-04')
            self.assertEqual(today, {**exact, 'status': 'previous'})
            for code in ('USD', 'USDC'):
                wrong = historical_close('binance', 'BTCUSDT', code, '2026-12-03')
                self.assertEqual((wrong['status'], wrong['price']), ('missing', ''))
            pair['base_asset'] = 'ETH'
            client.get.reset_mock()
            invalid = historical_close('binance', 'BTCUSDT', 'USDT', '2026-12-03')
            self.assertEqual((invalid['status'], invalid['price']), ('retry', ''))
            client.get.assert_not_called()

    def test_binance_long_symbol_is_not_restricted_by_yahoo_ticker_length(self):
        from unittest.mock import patch
        from investments.trade_close import historical_close, intraday_prices

        symbol = 'ABCDEFGHIJKLMUSDC'
        point = {'currency': 'USDC', 'price': '1.25', 'source': 'binance_daily_close', 'as_traded': True}
        data = {'zone': 'UTC', 'points': {'2025-12-03': point}}
        with patch('investments.market_history_cache.cached_series', return_value={'stale': False, 'data': data}):
            self.assertEqual(historical_close('binance', symbol, 'USDC', '2025-12-03')['price'], '1.25')
        with patch('investments.intraday_market.provider_intraday', return_value={}) as provider:
            intraday_prices('binance', symbol, 'USDC')
            provider.assert_called_once_with('binance', symbol)
            provider.reset_mock()
            intraday_prices('binance', 'BTC.USDT', 'USDT')
            provider.assert_not_called()

    def test_exact_close_and_honest_missing(self):
        from investments.trade_close import select_close
        now = datetime(2026, 12, 21, 12, tzinfo=timezone.utc)
        data = {'2026-12-03': {'price': '780.00', 'currency': 'USD', 'source': 'yahoo_daily_close', 'as_traded': True}}
        self.assertEqual(select_close('yahoo', 'CSPX.L', 'USD', '2026-12-03', data, now=now)['price'], '780.00')
        self.assertEqual(select_close('yahoo', 'CSPX.L', 'USD', '2026-12-04', data, now=now)['status'], 'missing')

    def test_canary_route_is_explicit(self):
        from miniapp.investments_canary_boundary import API_ROUTES
        self.assertIn(('trade-close/', 'trade_close', ('GET',)), API_ROUTES)
        from investments import views
        self.assertTrue(callable(views.trade_close))

    def test_unknown_session_calendar_does_not_infer_weekend(self):
        from unittest.mock import patch
        from investments.trade_close import historical_close
        series = {'stale': False, 'data': {'zone': 'UTC', 'weekday_sessions': False, 'points': {
            '2025-12-05': {'price': '780.00', 'currency': 'USD', 'source': 'yahoo_daily_close', 'as_traded': True}}}}
        with patch('investments.market_history_cache.cached_series', return_value=series):
            self.assertEqual(historical_close('yahoo', 'CSPX.L', 'USD', '2025-12-06')['status'], 'missing')

    def test_previous_requires_proof_and_never_future_or_wrong_currency(self):
        from investments.trade_close import select_close
        now = datetime(2026, 12, 21, 12, tzinfo=timezone.utc)
        data = {'2026-12-04': {'price': '780.00', 'currency': 'USD', 'source': 'yahoo_daily_close', 'as_traded': True}}
        self.assertEqual(select_close('yahoo', 'CSPX.L', 'USD', '2026-12-05', data, now=now, previous_allowed=True)['status'], 'previous')
        self.assertEqual(select_close('yahoo', 'CSPX.L', 'GBP', '2026-12-04', data, now=now)['status'], 'missing')
        self.assertEqual(select_close('yahoo', 'CSPX.L', 'USD', '2026-12-22', data, now=now, previous_allowed=True)['status'], 'missing')

    def test_guard_failure_and_stale_are_retry(self):
        from unittest.mock import patch
        from investments.trade_close import historical_close
        with patch('investments.market_history_cache.cached_series', side_effect=ValueError('budget')):
            self.assertEqual(historical_close('yahoo', 'CSPX.L', 'USD', '2025-12-03')['status'], 'retry')
        with patch('investments.market_history_cache.cached_series', return_value={'stale': True}):
            self.assertEqual(historical_close('yahoo', 'CSPX.L', 'USD', '2025-12-03')['status'], 'retry')

    def test_yahoo_uses_close_not_adjusted_and_refuses_pre_split_units(self):
        from unittest.mock import patch, MagicMock
        from investments.trade_close import _load, _quote_window
        def stamp(day):
            return int(datetime.fromisoformat(day + 'T08:00:00+00:00').timestamp())
        chart = {'meta': {'symbol': 'CSPX.L', 'currency': 'GBp', 'exchangeTimezoneName': 'Europe/London',
                         'instrumentType': 'ETF', 'exchangeName': 'LSE', 'priceHint': 2, 'dataGranularity': '1d'},
                 'timestamp': [stamp('2025-12-03'), stamp('2025-12-04')],
                 'indicators': {'quote': [{'close': [78000, 79000]}], 'adjclose': [{'adjclose': [1, 2]}]},
                 'events': {'splits': {}}}
        client = MagicMock()
        client.__enter__.return_value = client
        client.get.return_value.json.return_value = {'chart': {'result': [chart]}}
        with patch('investments.trade_close.httpx.Client', return_value=client), patch('miniapp.yahoo_quotes.admit_history_refresh', return_value=True):
            def window():
                return _quote_window(_load('yahoo', 'CSPX.L'), date(2025, 12, 4))

            result = window()
            self.assertEqual(result['2025-12-03']['price'], '780.0000')
            self.assertEqual(result['2025-12-03']['currency'], 'GBP')
            chart['events']['splits'] = {'split': {'date': stamp('2025-12-04')}}
            self.assertNotIn('2025-12-03', window())
            self.assertIn('2025-12-04', window())

    def test_aggregated_max_retries_daily_from_first_trade_and_never_uses_monthly_prices(self):
        from unittest.mock import patch
        from investments.trade_close import historical_close
        from investments.tests.test_shared_market_history import MemoryRedis
        from miniapp import yahoo_quotes

        first = int(datetime(1969, 5, 1, 14, tzinfo=timezone.utc).timestamp())
        meta = dict(symbol='OLD', currency='USD', exchangeTimezoneName='America/New_York',
                    firstTradeDate=first, priceHint=2, dataGranularity='1mo')

        def reply(granularity, price):
            return {'chart': {'result': [{'meta': dict(meta, dataGranularity=granularity),
                    'timestamp': [first], 'indicators': {'quote': [{'close': [price]}]}}]}}

        cases = [('1d', False, 'exact', '12.00'), ('1mo', False, 'retry', ''), ('1d', True, 'missing', '')]
        for interval, split, status, expected in cases:
            redis = MemoryRedis()
            with (self.subTest(interval=interval, split=split),
                  patch('investments.market_history_cache._guard_redis', return_value=redis),
                  patch('miniapp.yahoo_quotes._guard_redis', return_value=redis),
                  patch('investments.trade_close.httpx.Client') as client):
                get = client.return_value.__enter__.return_value.get
                aggregate = reply('1mo', 999)
                if split:
                    aggregate['chart']['result'][0]['events'] = {'splits': {'1': {'date': first + 86400}}}
                get.return_value.json.side_effect = [aggregate, reply(interval, 12)]
                quote = historical_close('yahoo', 'OLD', 'USD', '1969-05-01')
                self.assertEqual(quote['price'], expected)
                self.assertEqual(quote['status'], status)
                self.assertEqual(get.call_count, 2)
                params = get.call_args.kwargs['params']
                self.assertLessEqual(params['period1'], first)
                self.assertGreater(params['period2'], first)
                self.assertEqual((params['interval'], params['events']), ('1d', 'splits'))
                budget = [v for k, v in redis.values.items() if k.startswith(yahoo_quotes.YAHOO_GUARD_PREFIX + ':provider:')]
                self.assertEqual(sum(budget), 2)

    def test_coarse_series_cannot_trigger_an_unbudgeted_second_request(self):
        from unittest.mock import patch
        from investments.trade_close import _load

        meta = dict(symbol='OLD', dataGranularity='1wk', firstTradeDate=0)
        with (patch('miniapp.yahoo_quotes.admit_history_refresh', side_effect=[True, False]),
              patch('investments.trade_close.httpx.Client') as client):
            get = client.return_value.__enter__.return_value.get
            get.return_value.json.return_value = {'chart': {'result': [{'meta': meta}]}}
            with self.assertRaisesRegex(ValueError, 'history_budget'):
                _load('yahoo', 'OLD')
            get.assert_called_once()

    def test_confirmed_holidays_but_not_unexplained_gaps(self):
        from unittest.mock import patch
        from investments.trade_close import historical_close
        for exchange, symbol, holiday, prior in [('LSE', 'CSPX.L', '2026-12-28', '2026-12-24'),
                                                  ('NMS', 'MSFT', '2026-11-26', '2026-11-25')]:
            series = {'stale': False, 'data': {'exchange': exchange, 'zone': 'UTC', 'weekday_sessions': True, 'points': {
                prior: {'price': '780.00', 'currency': 'USD', 'source': 'yahoo_daily_close', 'as_traded': True}}}}
            # Freeze the clock past the holiday without changing the operation date.
            from unittest.mock import MagicMock
            clock = MagicMock(wraps=datetime)
            clock.now.return_value = datetime(2027, 1, 5, 12, tzinfo=timezone.utc)
            with patch('investments.market_history_cache.cached_series', return_value=series), patch('investments.trade_close.datetime', clock):
                self.assertEqual(historical_close('yahoo', symbol, 'USD', holiday)['status'], 'previous')
                self.assertEqual(historical_close('yahoo', symbol, 'USD', '2026-12-29')['status'], 'missing')

    def test_yahoo_price_hint_removes_float_noise(self):
        from investments.trade_close import provider_price
        self.assertEqual(provider_price(799.8599853515625, 2, 'USD'), '799.86')
        self.assertEqual(provider_price('780.00', 2, 'USD'), '780.00')


class ReadOnlyTradeCloseProbe(SimpleTestCase):
    @unittest.skipUnless(os.environ.get('MCF_TRADE_CLOSE_LIVE') == '1', 'Explicit read-only provider opt-in required')
    def test_existing_yahoo_public_integration(self):
        import json
        from investments.trade_close import _load, _quote_window, select_close
        data = _load('yahoo', 'CSPX.L')
        result = select_close('yahoo', 'CSPX.L', 'USD', '2026-12-03', _quote_window(data, date(2026, 12, 3)))
        print('READ_ONLY_TRADE_CLOSE ' + json.dumps({'result': result, 'zone': data['zone'],
            'exchange': data.get('exchange'), 'completed_points': len(data['prices']), 'financial_writes': False}, sort_keys=True))
        self.assertEqual(result['status'], 'exact')