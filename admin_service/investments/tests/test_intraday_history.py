"""Provider-shaped transport fixtures; no network or fabricated market interpolation."""
import unittest
from datetime import datetime, timezone
from investments import portfolio_history
from unittest.mock import patch
from investments.tests.test_shared_market_history import MemoryRedis
import httpx


class IntradaySafetyTests(unittest.TestCase):
    def test_usdt_never_becomes_usd_without_intraday_fx(self):
        result = portfolio_history.intraday_portfolio(
            {'positions': [{'currency': 'USDT'}]},
            now=datetime(2026, 12, 13, 12, tzinfo=timezone.utc))
        self.assertEqual(result['reason'], 'intraday_fx_required')
        self.assertEqual(result['points'], [])

    def test_recent_opening_cash_has_no_invented_utc_timestamp(self):
        result = portfolio_history.intraday_portfolio(
            {'accounts': [{'id': 'a', 'cash_mode': 'complete', 'opening_cash': [
                {'date': '2026-12-12', 'currency': 'USD', 'amount': '100'}]}]},
            now=datetime(2026, 12, 13, 12, tzinfo=timezone.utc))
        self.assertEqual(result['reason'], 'intraday_ledger_timestamp_required')


    def test_date_only_trade_inside_window_fails_closed_before_provider_io(self):
        projection = {'accounts': [{'id': 'a', 'cash_mode': 'complete'}],
                      'events': [{'trade_date': '2026-12-13'}]}
        def forbidden(*args):
            self.fail('Ambiguous trade must not trigger market I/O')
        result = portfolio_history.intraday_portfolio(
            projection, now=datetime(2026, 12, 13, 12, tzinfo=timezone.utc),
            history_loader=forbidden)
        self.assertEqual(result['points'], [])
        self.assertEqual(result['reason'], 'intraday_ledger_timestamp_required')
        self.assertFalse(result['interpolated'])

    def test_binance_rolling_day_uses_only_completed_candle_close_and_verified_unit(self):
        from investments.intraday_market import provider_intraday
        now = datetime(2026, 12, 13, 12, tzinfo=timezone.utc)
        end = int(now.timestamp() * 1000)
        # Binance Spot kline wire shape (open, OHLC, volume, close-time, ...).
        rows = [[end - 600000, '10', '13', '9', '12.25', '100', end - 300001,
                 '1225', 10, '50', '600', '0'],
                [end - 300000, '12', '14', '11', '13.5', '80', end - 1,
                 '1080', 9, '40', '500', '0'],
                [end, '13', '15', '12', '14', '10', end + 299999,
                 '140', 1, '5', '70', '0']]
        requests = []
        def respond(request):
            requests.append(request)
            return httpx.Response(200, json=rows)
        with httpx.Client(transport=httpx.MockTransport(respond)) as client, \
             patch('investments.binance.verified_quote_currency', return_value='USDT'), \
             patch('investments.market_history_cache._guard_redis', return_value=MemoryRedis()):
            result = provider_intraday('binance', 'ETHUSDT', now=now, client=client)
        self.assertEqual([point['price'] for point in result['points']], ['12.25', '13.5'])
        self.assertEqual(result['currency'], 'USDT')
        self.assertEqual(result['points'][-1]['as_of'], '2026-12-13T11:59:59.999000+00:00')
        self.assertEqual(requests[0].url.params['interval'], '5m')
        self.assertLessEqual(int(requests[0].url.params['limit']), 300)
        self.assertFalse(result['interpolated'])
