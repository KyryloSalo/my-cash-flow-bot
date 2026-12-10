import json
from types import SimpleNamespace
from unittest.mock import patch

from django.test import SimpleTestCase, RequestFactory, override_settings
from django.core.cache import cache

from investments import binance, views


class BinanceCatalogTests(SimpleTestCase):
    def setUp(self):
        cache.clear()

    def test_bitcoin_name_matches_spot_btc_and_excludes_non_spot(self):
        exchange = {"symbols": [
            {"symbol": "BTCUSDT", "status": "TRADING", "baseAsset": "BTC", "quoteAsset": "USDT", "isSpotTradingAllowed": True},
            {"symbol": "BTCUSDC", "status": "TRADING", "baseAsset": "BTC", "quoteAsset": "USDC", "isSpotTradingAllowed": False},
        ]}
        with patch.object(binance, "_fetch_json", return_value=exchange):
            self.assertEqual([row["symbol"] for row in binance.search("Bitcoin")], ["BTCUSDT"])

    def test_refresh_failure_preserves_catalog_and_reports_stale(self):
        exchange = {"symbols": [{"symbol": "BTCUSDT", "status": "TRADING", "baseAsset": "BTC", "quoteAsset": "USDT"}]}
        with patch.object(binance, "_fetch_json", return_value=exchange):
            expected = binance.catalog()
        with patch.object(binance, "_fetch_json", side_effect=OSError("offline")):
            self.assertEqual(binance.catalog(refresh=True), expected)
        self.assertTrue(binance.catalog_info()["stale"])
        self.assertTrue(binance.catalog_info()["as_of"])

    def test_first_catalog_failure_is_controlled_value_error(self):
        with patch.object(binance, "_fetch_json", side_effect=OSError("offline")):
            with self.assertRaises(ValueError):
                binance.catalog()

    def test_catalog_search_maps_quote_listings_to_one_base_instrument(self):
        exchange = {"symbols": [
            {"symbol": "BTCUSDT", "status": "TRADING", "baseAsset": "BTC", "quoteAsset": "USDT"},
            {"symbol": "BTCEUR", "status": "TRADING", "baseAsset": "BTC", "quoteAsset": "EUR"},
            {"symbol": "ETHUSDT", "status": "TRADING", "baseAsset": "ETH", "quoteAsset": "USDT"},
        ]}
        with patch.object(binance, "_fetch_json", return_value=exchange):
            rows = binance.search("btc")
        self.assertEqual(len(rows), 2)
        self.assertEqual({x["symbol"] for x in rows}, {"BTCUSDT", "BTCEUR"})

    def test_ticker_is_decimal_and_never_usd_converted(self):
        with patch.object(binance, "_fetch_json", return_value={"symbol": "BTCUSDT", "price": "50000.12"}), patch.object(binance, "catalog", return_value=[{"symbol": "BTCUSDT", "quote_asset": "USDT"}]):
            result = binance.ticker("BTCUSDT")
        self.assertEqual(result["price"], "50000.12")
        self.assertEqual(result["quote_asset"], "USDT")
        self.assertNotIn("USD", result)


class BinanceEndpointTests(SimpleTestCase):
    @override_settings(ROOT_URLCONF="config.urls")
    def test_search_endpoint_requires_authenticated_access_and_returns_contract(self):
        request = RequestFactory().get("/app/api/investments/binance/search/", {"q": "btc"})
        actor = SimpleNamespace(pk=7)
        with patch("investments.views._access", return_value=actor), patch("investments.binance.catalog_info", return_value={"as_of": None, "stale": False}), patch("investments.binance.search", return_value=[{"base_asset": "BTC", "listings": []}]) as search:
            response = views.binance_search(request)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(json.loads(response.content), {"pairs": [{"base_asset": "BTC", "listings": []}], "total_pairs": 1, "total_assets": 1, "as_of": None, "stale": False})
        search.assert_called_once_with("btc")
