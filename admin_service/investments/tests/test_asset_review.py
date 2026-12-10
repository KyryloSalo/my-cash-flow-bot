"""Independent chart review regression seams; fixtures are synthetic, not quotes."""
import unittest
from unittest.mock import patch
from investments.asset_history import asset_price_histories
from investments.paging import page_state

class ChartReviewTests(unittest.TestCase):
    def test_journal_search_matches_all_listings_and_normalizes_asset_names(self):
        trade = dict(id='trade', account_id='own', instrument_id='btc', currency='USD',
                     kind='buy', trade_date='2025-01-01', quantity='1', price='2')
        source = dict(events=[trade], instruments=[dict(id='btc', name='Bitcoin Fund', listings=[
            {'ticker': 'BTCUSDT'}, {'ticker': 'BTCEUR'}, {'symbol': 'BTCGBP'}, 'BTCCHF', None,
        ])])
        for query in (' btceur ', 'ｂｔｃｕｓｄｔ', 'Bitcoin   Fund', 'btcgbp', 'btcchf'):
            with self.subTest(query=query):
                self.assertEqual(page_state(source, {'search': query})['events'], [trade])
        self.assertEqual(page_state(source, {'search': 'none'})['events'], [])

    def test_chart_trades_survive_500_events_and_journal_filters(self):
        events = [dict(id=str(i), account_id='own', instrument_id='btc', currency='USD', kind='buy' if i == 0 else 'sell', trade_date='2025-01-01' if i == 0 else '2026-11-01', quantity='1', price='2') for i in range(500)]
        events.append(dict(events[0], id='other', account_id='other'))
        source = dict(events=events, instruments=[dict(id='btc', name='Bitcoin', listings=[])], accounts=[dict(id='own'),dict(id='other')])
        for query in ({'page':'1'}, {'page':'2'}, {'kind':'sell'}, {'year':'2026'}, {'search':'no matches'}):
            result = page_state(source, {**query, 'account_id':'own'})
            self.assertEqual(len(result.get('chart_trades', [])), 500)
            self.assertIn('0', {e['id'] for e in result['chart_trades']})
            self.assertEqual({e['account_id'] for e in result['chart_trades']}, {'own'})

    def test_binance_catalog_currency_rejects_usdt_as_usd(self):
        projection = dict(positions=[dict(instrument_id='btc',currency='USD')],events=[],instruments=[dict(id='btc',listings=[dict(exchange='binance',ticker='BTCUSDT',currency='USD')])])
        with patch('investments.binance.resolve_symbol', return_value=dict(symbol='BTCUSDT',base_asset='BTC',quote_asset='USDT')):
            result = asset_price_histories(projection, history_loader=lambda *_:{'2026-11-01':dict(price='90000',currency=None)})
        self.assertEqual(result['btc|USD']['status'], 'unavailable')
        self.assertEqual(result['btc|USD']['points'], [])

    def test_51_event_old_buy_and_account_selection(self):
        events = [dict(id=str(i), account_id='own', instrument_id='a', currency='USD', kind='buy' if i == 0 else 'sell', trade_date='2026-01-01', price='2',quantity='1') for i in range(51)]
        source = dict(events=events+[dict(events[0],id='foreign',account_id='other')], instruments=[dict(id='a')])
        self.assertNotIn('0',{e['id'] for e in page_state(source,{'page':'1'})['events']})
        self.assertIn('0',{e['id'] for e in page_state(source,{'page':'1'})['chart_trades']})
        self.assertEqual([e['id'] for e in page_state(source,{'account_id':'other'})['chart_trades']],['foreign'])
        self.assertEqual(page_state(source,{'account_id':'forged'})['chart_trades'],[])
        self.assertEqual(len(source['events']),52)

    def projection(self, currency='USDT', ticker='BTCUSDT', provider='binance'):
        return dict(positions=[dict(instrument_id='a',currency=currency)],events=[],instruments=[dict(id='a',listings=[dict(exchange=provider,ticker=ticker,currency=currency)])])

    def test_verified_usdt_accepted_and_cached_close_reverified_after_metadata_change(self):
        values={'2026-11-01':dict(price='90000',currency=None)}
        pair=dict(symbol='BTCUSDT',base_asset='BTC',quote_asset='USDT')
        with patch('investments.binance.resolve_symbol', return_value=pair) as resolver:
            result=asset_price_histories(self.projection(),history_loader=lambda *_:values)
            self.assertEqual(result['a|USDT']['points'][0]['price'],'90000')
            resolver.return_value={**pair,'quote_asset':'USD'}
            self.assertEqual(asset_price_histories(self.projection(),history_loader=lambda *_:values)['a|USDT']['status'],'unavailable')
            self.assertEqual(resolver.call_count,2)

    def test_bad_or_missing_catalog_and_malformed_symbols_are_unavailable(self):
        values={'2026-11-01':dict(price='90000',currency=None)}
        for pair in (None, [], 'BTCUSDT', {}, {'symbol':'ETHUSDT','base_asset':'ETH','quote_asset':'USDT'}, {'symbol':'BTCUSDT','base_asset':'BTC','quote_asset':None}):
            with self.subTest(pair=pair), patch('investments.binance.resolve_symbol',return_value=pair):
                self.assertEqual(asset_price_histories(self.projection(),history_loader=lambda *_:values)['a|USDT']['points'],[])
        for error in (ValueError('unknown_symbol'),OSError('catalog unavailable')):
            with patch('investments.binance.resolve_symbol',side_effect=error):
                result=asset_price_histories(self.projection(),history_loader=lambda *_:values)['a|USDT']
                self.assertEqual(result['status'],'unavailable')
                self.assertIsNotNone(result['reason'])
        for ticker in ('btcUSDT','BTC/USDT',' BTCUSDT','NOTEXIST'):
            with patch('investments.binance.resolve_symbol',side_effect=ValueError('unknown_symbol')):
                self.assertEqual(asset_price_histories(self.projection(ticker=ticker),history_loader=lambda *_:values)['a|USDT']['status'],'unavailable')

    def test_yahoo_currency_must_be_present_and_exact(self):
        for currency in (None,'USDT','EUR'):
            result=asset_price_histories(self.projection('USD','AAPL','yahoo'),history_loader=lambda *_:{'2026-11-01':dict(price='200',currency=currency)})
            self.assertEqual(result['a|USD']['status'],'unavailable')

    def test_crypto_missing_daily_close_is_explicit_and_equity_weekend_is_not(self):
        pair=dict(symbol='BTCUSDT',base_asset='BTC',quote_asset='USDT')
        with patch('investments.binance.resolve_symbol',return_value=pair):
            result=asset_price_histories(self.projection(),history_loader=lambda *_:{day:dict(price='1',currency=None) for day in ('2026-11-06','2026-11-08')})['a|USDT']
        self.assertEqual(result['max_gap_days'],1)
        self.assertEqual(len(result['gaps']),1)
        result=asset_price_histories(self.projection('USD','AAPL','yahoo'),history_loader=lambda *_:{day:dict(price='1',currency='USD') for day in ('2026-11-06','2026-11-09','2026-11-30')})['a|USD']
        self.assertEqual(len(result['gaps']),1)
        self.assertEqual(result['gaps'][0]['after'],'2026-11-09')
        self.assertFalse(result['interpolated'])
        self.assertIn('no_exchange_calendar',result['gap_policy'])

if __name__ == '__main__':
    unittest.main()
