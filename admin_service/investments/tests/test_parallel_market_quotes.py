"""Bounded concurrent public quote reads for one investment state request."""
from collections import Counter
from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal
from threading import Lock
from time import sleep
from unittest.mock import patch

from django.test import SimpleTestCase, TransactionTestCase, override_settings

from investments import services
from miniapp.yahoo_quotes import Quote


@override_settings(CACHES={'default': {'BACKEND': 'django.core.cache.backends.dummy.DummyCache'}})
class MarketQuoteConcurrencyTests(SimpleTestCase):
    def test_eight_independent_quotes_overlap_but_never_exceed_four_workers(self):
        projection = {
            'accounts': [{'id': 'a', 'cash_mode': 'complete'}],
            'instruments': [{'id': f'i{i}', 'asset_type': 'stock',
                             'listings': [{'exchange': 'yahoo', 'ticker': f'SYN{i}', 'currency': 'USD'}]}
                            for i in range(8)],
            'valuations': [{'account_id': 'a', 'instrument_id': f'i{i}', 'currency': 'USD',
                            'quantity': '1', 'price': None, 'market_value': None} for i in range(8)],
            'cash': {'a': {'USD': '0'}}, 'events': [], 'rates': {}, 'warnings': [],
        }
        original = deepcopy(projection)
        guard = Lock()
        active = [0]
        peak = [0]
        symbols = []

        def quote(symbol, **kwargs):
            with guard:
                active[0] += 1
                peak[0] = max(peak[0], active[0])
                symbols.append(symbol)
            try:
                sleep(.06)
                return Quote(symbol, Decimal('100'), 'USD', datetime(2026, 12, 13, tzinfo=timezone.utc))
            finally:
                with guard:
                    active[0] -= 1

        with patch('miniapp.yahoo_quotes.get_cached_quote', side_effect=quote), \
             patch('investments.portfolio_usd.usd_overlay', side_effect=lambda data: data), \
             patch('investments.portfolio_history.preview_two_year_history', return_value=False), \
             patch('investments.portfolio_history.historical_portfolio', return_value={'points': [], 'gaps': []}), \
             patch('investments.portfolio_history.intraday_portfolio', return_value={'status': 'unavailable', 'points': [], 'start': None, 'end': None}), \
             patch('investments.dashboard_periods.dashboard_periods', return_value={}), \
             patch('investments.asset_history.asset_price_histories', return_value={}), \
             patch('investments.chart_trades.chart_trades', return_value=[]):
            result = services.market_valuations(projection)

        self.assertGreaterEqual(peak[0], 2, 'eight independent quote fetches remained serialized')
        self.assertLessEqual(peak[0], 4, 'provider concurrency is unbounded')
        self.assertEqual(Counter(symbols), Counter({f'SYN{i}': 1 for i in range(8)}))
        self.assertEqual([row['market_value'] for row in result['valuations']], ['100'] * 8)
        self.assertEqual(projection, original)


class PublicQuoteWorkerDatabaseTests(TransactionTestCase):
    def test_workers_read_fresh_committed_postgres_quotes_without_upstream_or_writes(self):
        from django.utils import timezone as django_timezone
        from miniapp.models import YahooQuoteCache
        now = django_timezone.now()
        for symbol in ('AAPL', 'MSFT'):
            YahooQuoteCache.objects.create(symbol=symbol, price=Decimal('125'), currency='USD',
                                           as_of=now, fetched_at=now)
        projection = {
            'accounts': [{'id': 'a', 'cash_mode': 'complete'}], 'cash': {'a': {'USD': '0'}},
            'events': [], 'rates': {}, 'warnings': [],
            'instruments': [{'id': symbol, 'asset_type': 'stock',
                             'listings': [{'exchange': 'yahoo', 'ticker': symbol, 'currency': 'USD'}]}
                            for symbol in ('AAPL', 'MSFT')],
            'valuations': [{'account_id': 'a', 'instrument_id': symbol, 'currency': 'USD',
                            'quantity': '2', 'price': None, 'market_value': None}
                           for symbol in ('AAPL', 'MSFT')],
        }
        with patch('miniapp.yahoo_quotes._admit_refresh', side_effect=AssertionError('No provider refresh expected')), \
             patch('investments.portfolio_usd.usd_overlay', side_effect=lambda data: data), \
             patch('investments.portfolio_history.preview_two_year_history', return_value=False), \
             patch('investments.portfolio_history.historical_portfolio', return_value={'points': [], 'gaps': []}), \
             patch('investments.portfolio_history.intraday_portfolio', return_value={'status': 'unavailable', 'points': []}), \
             patch('investments.dashboard_periods.dashboard_periods', return_value={}), \
             patch('investments.asset_history.asset_price_histories', return_value={}), \
             patch('investments.chart_trades.chart_trades', return_value=[]):
            result = services.market_valuations(projection)
        self.assertEqual([Decimal(row['market_value']) for row in result['valuations']], [Decimal('250')] * 2)
        self.assertEqual(YahooQuoteCache.objects.count(), 2)
