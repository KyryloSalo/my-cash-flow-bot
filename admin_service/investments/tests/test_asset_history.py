import unittest
from unittest.mock import patch
from investments.asset_history import asset_price_histories

class AssetHistoryTests(unittest.TestCase):
    def setUp(self):
        resolver = patch('investments.binance.resolve_symbol', return_value={'symbol':'BTCUSDT','base_asset':'BTC','quote_asset':'USDT'})
        resolver.start()
        self.addCleanup(resolver.stop)
    def projection(self):
        return {'instruments':[{'id':'a','listings':[{'exchange':'yahoo','ticker':'VOD.L','currency':'GBP'}]}, {'id':'b','listings':[{'exchange':'binance','ticker':'BTCUSDT','currency':'USDT'}]}], 'positions':[{'instrument_id':'a','currency':'GBP'},{'instrument_id':'b','currency':'USDT'}], 'events':[]}
    def test_prices_are_native_units_not_holding_values(self):
        def loader(provider,symbol):
            return {'2026-11-01':{'price':'1.23' if provider=='yahoo' else '90000','currency':'GBP' if provider=='yahoo' else None,'as_of':'2026-11-01T00:00:00+00:00','source':provider}}
        result=asset_price_histories(self.projection(),history_loader=loader)
        self.assertEqual(result['a|GBP']['points'][0]['price'],'1.23')
        self.assertEqual(result['b|USDT']['currency'],'USDT')
        self.assertEqual(result['b|USDT']['points'][0]['price'],'90000')
    def test_missing_or_wrong_currency_is_unavailable_not_zero(self):
        result=asset_price_histories(self.projection(),history_loader=lambda *_:{'2026-11-01':{'price':'2','currency':'EUR'}})
        self.assertEqual(result['a|GBP']['points'],[])
        self.assertEqual(result['a|GBP']['status'],'unavailable')
    def test_only_scoped_position_or_event_instruments_are_requested(self):
        projection=self.projection();projection['positions']=projection['positions'][:1]
        calls=[]
        asset_price_histories(projection,history_loader=lambda *key:calls.append(key) or {})
        self.assertEqual(calls,[('yahoo','VOD.L')])
    def test_provider_failure_is_explicit(self):
        def fail(*_): raise ValueError('provider unavailable')
        result=asset_price_histories(self.projection(),history_loader=fail)
        self.assertEqual(result['b|USDT']['status'],'unavailable')
