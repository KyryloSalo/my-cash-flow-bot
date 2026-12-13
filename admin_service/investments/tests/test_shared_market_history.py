import json
import unittest
from unittest.mock import Mock

from investments import portfolio_history


class MemoryRedis:
    """Redis protocol seam only; production cache policy executes unchanged."""
    def __init__(self):
        self.values = {}
        self.ttls = {}

    def get(self, key):
        return self.values.get(key)

    def set(self, key, value, *, ex=None, nx=False):
        if nx and key in self.values:
            return False
        self.values[key] = value
        self.ttls[key] = ex
        return True

    def pipeline(self, **kwargs):
        self.commands = []
        return self

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def incr(self, key):
        self.commands.append(('incr', key))
        return self

    def expire(self, key, seconds):
        self.commands.append(('expire', key, seconds))
        return self

    def execute(self):
        result = []
        for op, key, *args in self.commands:
            if op == 'incr':
                self.values[key] = int(self.values.get(key, 0)) + 1
                result.append(self.values[key])
            else:
                self.ttls[key] = args[0]
                result.append(True)
        return result


class SharedHistoryTests(unittest.TestCase):
    def test_redis_outage_serves_local_last_good_without_retrying_each_reopen(self):
        from django.core.cache import cache
        from redis.exceptions import ConnectionError
        from unittest.mock import patch
        key = 'investments:daily-close:v3-shared:yahoo:OUTAGE:1y'
        cache.clear()
        cache.set(key + ':last-good', {'2026-12-12': {'price': '123', 'as_of': 'original'}}, 86400)
        with patch('investments.portfolio_history.preview_two_year_history', return_value=False), \
             patch('investments.market_history_cache._guard_redis', side_effect=ConnectionError('offline')) as redis, \
             patch('investments.portfolio_history.httpx.Client') as provider:
            first = portfolio_history.provider_history('yahoo', 'OUTAGE')
            second = portfolio_history.provider_history('yahoo', 'OUTAGE')
        self.assertTrue(first['2026-12-12']['stale'])
        self.assertEqual(first, second)
        self.assertEqual(redis.call_count, 1)
        provider.assert_not_called()


    def test_corrupt_shared_cache_fails_closed_without_provider_io(self):
        from investments.market_history_cache import cached_series
        redis = MemoryRedis()
        redis.get = Mock(return_value='{"data": []}')
        loader = Mock(return_value={})
        with self.assertRaises(ValueError):
            cached_series('binance', 'daily:CORRUPT', loader, redis=redis, fresh_for=60)
        loader.assert_not_called()

    def test_oversized_provider_response_never_fills_shared_cache(self):
        from investments.market_history_cache import cached_series, PREFIX
        redis = MemoryRedis()
        loader = Mock(return_value={'points': [{'price': '9' * (2 * 1024 * 1024)}]})
        with self.assertRaisesRegex(ValueError, 'oversized_history_payload'):
            cached_series('yahoo', 'daily:OVERSIZED', loader, redis=redis, now=1000, fresh_for=60)
        self.assertEqual(loader.call_count, 1)
        self.assertFalse(any(key.startswith(PREFIX + ':yahoo:') and not key.endswith(':refresh') for key in redis.values))

    def test_three_day_provider_ban_is_not_shortened_to_one_day(self):
        import httpx
        from investments.market_history_cache import cached_series, PREFIX
        redis = MemoryRedis()
        response = httpx.Response(418, headers={'Retry-After': '259200'},
                                  request=httpx.Request('GET', 'https://example.invalid'))
        failure = httpx.HTTPStatusError('banned', request=response.request, response=response)
        with self.assertRaises(httpx.HTTPStatusError):
            cached_series('binance', 'intraday:BANNED', Mock(side_effect=failure),
                          redis=redis, now=1000, fresh_for=60)
        self.assertGreaterEqual(redis.ttls[PREFIX + ':blocked:binance'], 259200)


    def test_provider_daily_history_survives_local_cache_clear_without_refetch(self):
        from django.core.cache import cache
        from unittest.mock import patch
        from investments.portfolio_history import provider_history
        redis = MemoryRedis()
        payload = {'chart': {'result': [{'meta': {'currency': 'USD'},
                   'timestamp': [1765486800], 'indicators': {'quote': [{'close': [123.45]}]}}]}}
        with patch('investments.market_history_cache._guard_redis', return_value=redis), \
             patch('investments.portfolio_history.preview_two_year_history', return_value=False), \
             patch('miniapp.yahoo_quotes.admit_history_refresh', return_value=True), \
             patch('investments.portfolio_history.httpx.Client') as client:
            client.return_value.__enter__.return_value.get.return_value.json.return_value = payload
            cache.clear()
            first = provider_history('yahoo', 'SHARED')
            cache.clear()  # A second process has no LocMem entries.
            second = provider_history('yahoo', 'SHARED')
        self.assertEqual(first, second)
        self.assertEqual(client.return_value.__enter__.return_value.get.call_count, 1)

    def test_two_workers_share_completed_bars_for_24_hours_not_current_quotes(self):
        from investments.market_history_cache import cached_series
        redis = MemoryRedis()
        loader = Mock(return_value={'2026-12-12': {'price': '123', 'as_of': '2026-12-12T21:00:00+00:00'}})
        first = cached_series('yahoo', 'daily:AAPL', loader, redis=redis, now=1000, fresh_for=86400)
        second = cached_series('yahoo', 'daily:AAPL', loader, redis=redis, now=2000, fresh_for=86400)
        self.assertEqual(first['data'], second['data'])
        self.assertFalse(second['stale'])
        self.assertEqual(loader.call_count, 1)
        self.assertEqual(max(redis.ttls.values()), 86400)

    def test_reentrant_worker_never_fetches_same_series_while_owner_is_loading(self):
        from investments.market_history_cache import cached_series
        redis = MemoryRedis()
        nested = Mock(return_value={'bad': 'duplicate'})
        def load():
            with self.assertRaises(ValueError):
                cached_series('binance', 'intraday:BTCUSDT', nested,
                              redis=redis, now=1000, fresh_for=60)
            return {'price': '123'}
        result = cached_series('binance', 'intraday:BTCUSDT', load,
                               redis=redis, now=1000, fresh_for=60)
        self.assertEqual(result['data'], {'price': '123'})
        nested.assert_not_called()

    def test_last_good_is_served_stale_after_provider_failure_with_original_timestamp(self):
        from investments.market_history_cache import cached_series
        redis = MemoryRedis()
        first = cached_series('binance', 'intraday:BTCUSDT', lambda: {'as_of': 'original'},
                              redis=redis, now=1000, fresh_for=60)
        redis.values = {k: v for k, v in redis.values.items() if not k.endswith(':refresh')}
        failed = Mock(side_effect=OSError('offline'))
        result = cached_series('binance', 'intraday:BTCUSDT', failed,
                               redis=redis, now=2000, fresh_for=60)
        self.assertTrue(result['stale'])
        self.assertEqual(result['data'], first['data'])
        self.assertEqual(result['fetched_at'], 1000)

    def test_provider_budget_bounds_distinct_symbols_across_workers(self):
        from investments.market_history_cache import cached_series
        redis = MemoryRedis()
        loader = Mock(return_value={})
        for index in range(30):
            cached_series('binance', f'daily:{index}', loader, redis=redis, now=1000, fresh_for=60)
        with self.assertRaises(ValueError):
            cached_series('binance', 'daily:overflow', loader, redis=redis, now=1000, fresh_for=60)
        self.assertEqual(loader.call_count, 30)

    def test_429_retry_after_stops_other_symbols_for_that_provider(self):
        import httpx
        from investments.market_history_cache import cached_series, PREFIX
        redis = MemoryRedis()
        response = httpx.Response(429, headers={'Retry-After': '120'},
                                  request=httpx.Request('GET', 'https://example.invalid'))
        failure = httpx.HTTPStatusError('rate limit', request=response.request, response=response)
        with self.assertRaises(httpx.HTTPStatusError):
            cached_series('binance', 'intraday:A', Mock(side_effect=failure),
                          redis=redis, now=1000, fresh_for=60)
        nested = Mock(return_value={})
        with self.assertRaises(ValueError):
            cached_series('binance', 'intraday:B', nested, redis=redis, now=1001, fresh_for=60)
        nested.assert_not_called()
        self.assertEqual(redis.ttls[PREFIX + ':blocked:binance'], 120)
