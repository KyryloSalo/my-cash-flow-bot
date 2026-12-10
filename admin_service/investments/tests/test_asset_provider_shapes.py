"""Malformed external provider payloads must remain isolated to one history."""
import unittest
from unittest.mock import patch
from django.conf import settings
if not settings.configured:
    settings.configure(CACHES={'default': {'BACKEND': 'django.core.cache.backends.locmem.LocMemCache'}})
from django.core.cache import cache
from investments.asset_history import asset_price_histories
from investments import binance

class ProviderShapeTests(unittest.TestCase):
    def setUp(self):
        cache.clear()
    def projection(self):
        return {'instruments': [
            {'id':'a','listings':[{'exchange':'yahoo','ticker':'AAPL','currency':'USD'}]},
            {'id':'b','listings':[{'exchange':'binance','ticker':'BTCUSDT','currency':'USDT'}]}],
            'positions':[{'instrument_id':'a','currency':'USD'},{'instrument_id':'b','currency':'USDT'}], 'events':[]}
    def test_bad_history_shapes_do_not_abort_other_assets(self):
        valid={'2026-11-01':{'price':'2','currency':'USD'}}
        for malformed in (None, [], ['bad'], {'2026-11-01':None}, {'2026-11-01':[]},
                          {'2026-11-01': {'price':'2','currency':None}, '2026-11-02':None},
                          {None:{'price':'2','currency':None}}):
            with self.subTest(payload=malformed), patch.object(binance,'_fetch_json',return_value={'symbols':[{'symbol':'BTCUSDT','baseAsset':'BTC','quoteAsset':'USDT','status':'TRADING'}]}):
                result=asset_price_histories(self.projection(),history_loader=lambda p,s: valid if p=='yahoo' else malformed)
                self.assertEqual(result['a|USD']['status'],'available')
                self.assertEqual(result['b|USDT']['status'],'unavailable')
                self.assertEqual(result['b|USDT']['points'],[])
    def test_actual_catalog_parser_rejects_malformed_entries(self):
        valid={'symbol':'BTCUSDT','baseAsset':'BTC','quoteAsset':'USDT','status':'TRADING'}
        for entries in ([None], ['bad'], [None,valid], [valid,'bad'], [{'status':'TRADING','baseAsset':'BTC','quoteAsset':'USDT'}]):
            cache.clear()
            with self.subTest(entries=entries), patch.object(binance,'_fetch_json',return_value={'symbols':entries}):
                result=asset_price_histories(self.projection(),history_loader=lambda p,s:{'2026-11-01':{'price':'2','currency':'USD' if p=='yahoo' else None}})
                self.assertEqual(result['a|USD']['status'],'available')
                self.assertEqual(result['b|USDT']['status'],'unavailable')
    def test_false_usd_listing_still_fails_closed(self):
        projection=self.projection();projection['positions'][1]['currency']='USD';projection['instruments'][1]['listings'][0]['currency']='USD'
        with patch.object(binance,'_fetch_json',return_value={'symbols':[{'symbol':'BTCUSDT','baseAsset':'BTC','quoteAsset':'USDT','status':'TRADING'}]}):
            result=asset_price_histories(projection,history_loader=lambda *_:{'2026-11-01':{'price':'2','currency':None}})
        self.assertEqual(result['b|USD']['status'],'unavailable')
