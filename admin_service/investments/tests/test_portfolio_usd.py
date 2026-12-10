from unittest import TestCase
from investments.portfolio_usd import convert_valuations, usd_overlay
from unittest.mock import patch
from copy import deepcopy
from datetime import timedelta
from types import SimpleNamespace
from decimal import Decimal

import httpx
from django.core.cache import cache
from django.utils import timezone

class CashInclusiveTests(TestCase):
    def test_replayed_usdt_purchase_debits_cash_once_without_heuristic_subtraction(self):
        from investments.engine import replay
        from investments.tests.test_engine import event, rate
        events = [event('opening', 'opening_cash', '2025-01-01', currency='USDT', amount='100', sequence=0),
                  event('buy', 'buy', '2025-01-01', currency='USDT', instrument_id='usdt-holding', quantity='10', price='1', fees=[])]
        projection = replay(events, rate('2025-01-01', 'USDT', '40'), cash_mode='complete')
        self.assertEqual(projection['cash']['broker-a']['USDT'], '90')
        projection.update(accounts=[{'id': 'broker-a', 'cash_mode': 'complete'}], valuations=[{'instrument_id': 'usdt-holding', 'currency': 'USDT', 'market_value': '10'}])
        before = deepcopy(projection)
        with patch('investments.portfolio_usd.display_rates', return_value={'USDT': {'rate': '0.998'}}):
            result = usd_overlay(projection)
        self.assertEqual(result['cash_total_usd'], '89.82')
        self.assertEqual(result['total_usd'], '99.80')
        self.assertEqual(projection, before)

    def test_complete_empty_account_is_known_zero_not_partial(self):
        with patch('investments.portfolio_usd.display_rates', return_value={}):
            result = usd_overlay({'accounts': [{'id': 'a', 'cash_mode': 'complete'}], 'cash': {}, 'valuations': []})
        self.assertFalse(result['portfolio_partial'])
        self.assertEqual(result['cash_unknown_accounts'], [])
        self.assertEqual(result['total_usd'], '0.00')

    def test_authoritative_multicurrency_cash_in_total_without_mutation(self):
        projection = {'accounts': [{'id': 'a', 'cash_mode': 'complete'}], 'cash': {'a': {'USD': '50', 'USDT': '10'}}, 'valuations': [{'currency': 'USD', 'market_value': '100', 'instrument_id': 'USDT-position'}]}
        before = deepcopy(projection)
        with patch('investments.portfolio_usd.display_rates', return_value={'USD': {'rate': '1'}, 'USDT': {'rate': '0.998'}}) as rates:
            result = usd_overlay(projection)
        self.assertEqual(result['total_usd'], '159.98')
        self.assertEqual(result['cash_total_usd'], '59.98')
        self.assertEqual(result['cash_valuations'][1]['market_value_usd'], '9.980')
        self.assertIn('USDT', rates.call_args.args[0])
        self.assertEqual(projection, before)

    def test_unknown_cash_is_not_zero_but_complete_empty_cash_is_known_zero(self):
        projection = {'accounts': [{'id': 'a', 'cash_mode': 'incomplete'}, {'id': 'b', 'cash_mode': 'complete'}], 'cash': {'a': {'USD': '20'}}, 'valuations': []}
        with patch('investments.portfolio_usd.display_rates', return_value={'USD': {'rate': '1'}}):
            result = usd_overlay(projection)
        self.assertEqual(result['cash_unknown_accounts'], ['a'])
        self.assertEqual(result['cash_total_usd'], '0.00')
        self.assertTrue(result['portfolio_partial'])
        self.assertIsNone(result['cash_valuations'][0]['market_value_usd'])

    def test_missing_cash_fx_is_excluded_and_zero_needs_no_fx(self):
        projection = {'accounts': [{'id': 'a', 'cash_mode': 'complete'}], 'cash': {'a': {'EUR': '20', 'GBP': '0'}}, 'valuations': []}
        with patch('investments.portfolio_usd.display_rates', return_value={'USD': {'rate': '1'}}):
            result = usd_overlay(projection)
        self.assertTrue(result['portfolio_partial'])
        self.assertEqual(result['cash_valuations'][0]['usd_exclusion'], 'missing_fx')
        self.assertEqual(result['cash_valuations'][1]['market_value_usd'], '0')

class PortfolioUsdTests(TestCase):
    def setUp(self):
        from investments.usdt_quote import CACHE_KEY
        for key in (CACHE_KEY, f'{CACHE_KEY}:retry'):
            cache.delete(key)
            self.addCleanup(cache.delete, key)

    def test_usdt_rate_uses_coinbase_market_price_when_yahoo_is_unavailable(self):
        from investments.portfolio_usd import display_rates
        now = timezone.now()
        as_of = now - timedelta(minutes=1)
        projection = {'accounts': [{'id': 'a', 'cash_mode': 'complete'}],
                      'valuations': [{'currency': 'USDT', 'market_value': '4.934'}]}
        with patch('miniapp.yahoo_quotes.get_cached_quote', side_effect=ValueError('Yahoo unavailable')), \
             patch('httpx.get', return_value=httpx.Response(200, request=httpx.Request('GET', 'https://api.exchange.coinbase.com/products/USDT-USD/ticker'),
                   json={'price': '0.998', 'time': as_of.isoformat()})) as quote:
            result = usd_overlay(projection)
            rate = result['display_rates'].get('USDT')
            self.assertEqual(rate, {'rate': '0.998', 'source': 'Coinbase USDT-USD', 'as_of': as_of.isoformat(), 'stale': False})
            self.assertEqual(Decimal(result['valuations'][0]['market_value_usd']), Decimal('4.924132'))
            self.assertEqual(display_rates({'USDT'})['USDT'], rate)
            quote.assert_called_once()
            self.assertEqual(quote.call_args.args[0], 'https://api.exchange.coinbase.com/products/USDT-USD/ticker')
        self.assertEqual(projection['valuations'][0]['market_value'], '4.934')

    def test_fresh_yahoo_rate_does_not_contact_coinbase(self):
        from investments.portfolio_usd import display_rates
        quote = SimpleNamespace(price=Decimal('0.997'), as_of=timezone.now(), currency='USD', stale=False)
        with patch('miniapp.yahoo_quotes.get_cached_quote', return_value=quote), patch('httpx.get') as fetch:
            self.assertEqual(display_rates({'USDT'})['USDT']['source'], 'Yahoo USDT-USD')
            fetch.assert_not_called()

    def test_outage_uses_recent_saved_quote_until_it_expires(self):
        from investments.portfolio_usd import display_rates
        from investments.usdt_quote import CACHE_KEY, KEEP_FOR
        now = timezone.now()
        stamp = now - timedelta(hours=1)
        cache.set(CACHE_KEY, ('0.998', stamp))
        yahoo = SimpleNamespace(price=Decimal('0.999'), currency='USD', stale=True, as_of=stamp - timedelta(minutes=1))
        with patch('miniapp.yahoo_quotes.get_cached_quote', return_value=yahoo), \
             patch('httpx.get', side_effect=httpx.ConnectError('offline')) as fetch:
            self.assertEqual(display_rates({'USDT'})['USDT'], {
                'rate': '0.998', 'source': 'Coinbase USDT-USD', 'as_of': stamp.isoformat(), 'stale': True,
            })
            self.assertTrue(display_rates({'USDT'})['USDT']['stale'])
            fetch.assert_called_once()
            cache.set(CACHE_KEY, ('0.998', now - KEEP_FOR - timedelta(minutes=1)))
            yahoo.as_of = now - KEEP_FOR - timedelta(minutes=1)
            self.assertNotIn('USDT', display_rates({'USDT'}))

    def test_invalid_backup_quotes_do_not_create_a_usd_value(self):
        from investments.usdt_quote import CACHE_KEY, COINBASE_TICKER, coinbase_usdt_quote
        now = timezone.now()
        for payload in [[], {'price': 'NaN', 'time': now.isoformat()}, {'price': '0', 'time': now.isoformat()},
                        {'price': '0.998', 'time': now.replace(tzinfo=None).isoformat()},
                        {'price': '0.998', 'time': (now + timedelta(hours=1)).isoformat()}]:
            with self.subTest(payload=payload):
                cache.delete(f'{CACHE_KEY}:retry')
                response = httpx.Response(200, request=httpx.Request('GET', COINBASE_TICKER), json=payload)
                with patch('httpx.get', return_value=response):
                    self.assertIsNone(coinbase_usdt_quote(now=now))
                self.assertIsNone(cache.get(CACHE_KEY))

    def test_mixed_currency_uses_same_denominator(self):
        rows = [{'instrument_id': 'a', 'currency': 'USD', 'market_value': '100'}, {'instrument_id': 'b', 'currency': 'EUR', 'market_value': '100'}]
        result = convert_valuations(rows, {'USD': {'rate': '1'}, 'EUR': {'rate': '1.25'}})
        self.assertEqual(result['total_usd'], '225.00')
        self.assertEqual(result['valuations'][1]['market_value_usd'], '125.00')
        self.assertEqual(rows[1]['market_value'], '100')

    def test_missing_fx_is_excluded_not_zero(self):
        rows = [{'currency': 'USD', 'market_value': '100'}, {'currency': 'USDT', 'market_value': '900'}, {'currency': 'EUR', 'market_value': None}]
        result = convert_valuations(rows, {'USD': {'rate': '1'}})
        self.assertEqual(result['total_usd'], '100.00')
        self.assertIsNone(result['valuations'][1]['market_value_usd'])
        self.assertEqual(result['valuations'][1]['usd_exclusion'], 'missing_fx')
        self.assertEqual(result['valuations'][2]['usd_exclusion'], 'missing_price')

    def test_usdt_uses_actual_quote_not_parity(self):
        result = convert_valuations([{'currency': 'USDT', 'market_value': '1000'}], {'USDT': {'rate': '0.998'}})
        self.assertEqual(result['total_usd'], '998.00')

    def test_zero_is_valid_not_missing(self):
        result = convert_valuations([{'currency': 'USD', 'market_value': '0'}], {'USD': {'rate': '1'}})
        self.assertEqual(result['total_usd'], '0.00')
        self.assertEqual(result['valuations'][0]['market_value_usd'], '0')
        self.assertIsNone(result['valuations'][0]['usd_exclusion'])

    def test_source_metadata_preserved(self):
        fx = {'rate': '1.2', 'source': 'test fixture', 'as_of': '2026-11-10', 'stale': True}
        result = convert_valuations([{'currency': 'EUR', 'market_value': '1'}], {'EUR': fx})
        self.assertEqual(result['valuations'][0]['display_fx'], fx)
