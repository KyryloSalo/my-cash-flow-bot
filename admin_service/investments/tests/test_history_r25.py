from datetime import date
from unittest import TestCase
from unittest.mock import patch
from django.test import override_settings
from investments.portfolio_history import historical_portfolio, provider_history


class TwoYearHistoryTests(TestCase):
    @override_settings(INVESTMENTS_MARKET_PREVIEW=True)
    def test_preview_defaults_to_two_calendar_years_including_leap_day(self):
        result = historical_portfolio({}, today=date(2026, 2, 28), history_loader=lambda *_: {})
        self.assertEqual(result['start'], '2024-02-28')
        self.assertEqual(len(result['points']), 732)

    @override_settings(INVESTMENTS_MARKET_PREVIEW=False)
    def test_normal_fixture_keeps_one_year_default(self):
        result = historical_portfolio({}, today='2026-11-30', history_loader=lambda *_: {})
        self.assertEqual(len(result['points']), 366)

    @override_settings(INVESTMENTS_MARKET_PREVIEW=True)
    def test_preview_provider_requests_bounded_two_year_history(self):
        from django.core.cache import cache
        from investments.tests.test_shared_market_history import MemoryRedis
        cache.clear()
        # The host and image suites in CI share the Redis service. Isolate this
        # provider-argument test from their legitimate shared market history so
        # a prior 2y AAPL hit cannot skip its mocked upstream request.
        with patch('investments.market_history_cache._guard_redis', return_value=MemoryRedis()):
            with patch('miniapp.yahoo_quotes.admit_history_refresh', return_value=True), patch('investments.portfolio_history.httpx.Client') as client:
                client.return_value.__enter__.return_value.get.return_value.json.return_value = {'chart': {'result': [{'meta': {'currency': 'USD'}, 'timestamp': [], 'indicators': {'quote': [{'close': []}]}}]}}
                provider_history('yahoo', 'AAPL')
                self.assertEqual(client.return_value.__enter__.return_value.get.call_args.kwargs['params']['range'], '2y')
            with patch('investments.portfolio_history.httpx.Client') as client:
                client.return_value.__enter__.return_value.get.return_value.json.return_value = []
                provider_history('binance', 'BTCUSDT')
                self.assertEqual(client.return_value.__enter__.return_value.get.call_args.kwargs['params']['limit'], 740)

    @override_settings(INVESTMENTS_MARKET_PREVIEW=True)
    def test_two_year_replay_preserves_cash_and_uses_each_days_fx(self):
        from datetime import timedelta
        from decimal import Decimal
        from investments.asset_history import asset_price_histories
        start, end = date(2024, 11, 30), date(2026, 11, 30)
        history = {}
        fx = {}
        for offset in range((end - start).days + 1):
            day = (start + timedelta(days=offset)).isoformat()
            history[day] = {'price': str(Decimal('10') + offset), 'currency': None,
                            'as_of': day + 'T23:59:59+00:00', 'source': 'binance_daily_close'}
            fx[day] = {'price': '0.98' if offset < 365 else '1.02', 'currency': 'USD',
                       'as_of': day + 'T23:59:59+00:00', 'source': 'yahoo_daily_close'}
        projection = {'accounts': [{'id': 'a', 'cash_mode': 'complete', 'opening_cash': [
            {'date': (start - timedelta(days=1)).isoformat(), 'currency': 'USDT', 'amount': '100'}]}],
            'instruments': [{'id': 'i', 'listings': [{'exchange': 'binance', 'ticker': 'BTCUSDT', 'currency': 'USDT'}]}],
            'events': [{'id': 'buy', 'kind': 'buy', 'account_id': 'a', 'instrument_id': 'i',
                        'trade_date': start.isoformat(), 'quantity': '2', 'price': '10', 'currency': 'USDT'}], 'rates': {}}
        def load(provider, symbol):
            return history if provider == 'binance' else fx
        with patch('investments.binance.verified_quote_currency', return_value='USDT'):
            result = historical_portfolio(projection, today=end, history_loader=load)
            asset = asset_price_histories(projection, history_loader=load)['i|USDT']
        self.assertEqual(len(asset['points']), 731)
        self.assertFalse(asset['gaps'])
        for point in (result['points'][0], result['points'][365], result['points'][-1]):
            day = point['date']
            rate = Decimal(fx[day]['price'])
            self.assertFalse(point['partial'])
            self.assertEqual(Decimal(point['cash_total_usd']), Decimal('80') * rate)
            self.assertEqual(Decimal(point['total_usd']), (Decimal('80') + 2 * Decimal(history[day]['price'])) * rate)

    def test_window_still_rejects_unbounded_history(self):
        with self.assertRaises(ValueError):
            historical_portfolio({}, today='2026-11-30', start='2023-11-30', history_loader=lambda *_: {})
