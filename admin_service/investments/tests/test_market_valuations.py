from copy import deepcopy
from datetime import UTC, date, datetime
from decimal import Decimal
from unittest.mock import patch

from django.test import SimpleTestCase, override_settings

from investments import services
from miniapp.yahoo_quotes import Quote, YahooQuoteError


@override_settings(CACHES={"default": {"BACKEND": "django.core.cache.backends.dummy.DummyCache"}})
class MarketValuationTests(SimpleTestCase):
    def setUp(self):
        super().setUp()
        self.enterContext(patch("investments.services.timezone.localdate", return_value=date(2026, 11, 10)))
        self.enterContext(patch("investments.portfolio_usd.display_rates", return_value={}))
        self.enterContext(patch("miniapp.yahoo_quotes.admit_history_refresh", return_value=True))
        client = self.enterContext(patch("investments.portfolio_history.httpx.Client"))
        client.return_value.__enter__.return_value.get.side_effect = OSError("historical provider offline")
        self.enterContext(patch("investments.binance.resolve_symbol", return_value={
            "symbol": "BTCUSDT", "base_asset": "BTC", "quote_asset": "USDT",
        }))

    def test_yahoo_overlay_prices_positions_without_changing_ledger(self):
        state = self.fixture()
        state["instruments"][0]["listings"] = [{"exchange": "yahoo", "ticker": "AAPL", "currency": "USDT"}]
        original = deepcopy(state)
        quote = Quote("AAPL", Decimal("250"), "USDT", datetime(2026, 11, 10, tzinfo=UTC))
        with patch("miniapp.yahoo_quotes.get_cached_quote", return_value=quote):
            result = services.market_valuations(state)
        row = result["valuations"][0]
        self.assertEqual(row["valuation_source"], "yahoo")
        self.assertEqual(Decimal(row["market_value"]), Decimal("25"))
        self.assertEqual(row["quote_as_of"], quote.as_of.isoformat())
        self.assertEqual(state, original)
        self.assertEqual(result["events"], original["events"])

    def test_crypto_yahoo_quote_uses_shorter_freshness_without_changing_stock_default(self):
        from datetime import timedelta
        state = self.fixture()
        state['instruments'][0]['listings'] = [{'exchange':'yahoo','ticker':'ETH-USD','currency':'USDT'}]
        quote = Quote('ETH-USD', Decimal('100'), 'USDT', datetime(2026, 11, 10, tzinfo=UTC))
        with patch('miniapp.yahoo_quotes.get_cached_quote', return_value=quote) as provider:
            state['instruments'][0]['asset_type'] = 'crypto'
            services.market_valuations(state)
            self.assertEqual(provider.call_args.kwargs['ttl'], timedelta(minutes=5))
            provider.reset_mock()
            state['instruments'][0]['asset_type'] = 'stock'
            services.market_valuations(state)
            self.assertNotIn('ttl', provider.call_args.kwargs)

    def test_state_exposes_fail_closed_intraday_without_using_daily_carried_values(self):
        with patch('investments.binance.ticker', side_effect=ValueError('offline')):
            result = services.market_valuations(self.fixture())
        self.assertEqual(result['portfolio_intraday']['points'], [])
        self.assertEqual(result['portfolio_intraday']['status'], 'unavailable')
        self.assertEqual(result['portfolio_intraday']['reason'], 'intraday_fx_required')

    def fixture(self):
        return {"events": [{"id": "buy", "account_id": "broker", "instrument_id": "btc", "kind": "buy",
                            "quantity": "0.1", "price": "100", "currency": "USDT", "trade_date": "2026-10-05"}],
                "accounts": [{"id": "broker", "cash_mode": "incomplete"}],
                "instruments": [{"id": "btc", "listings": [{"exchange": "Binance", "ticker": "BTCUSDT", "currency": "USDT"}]}],
                "valuations": [{"account_id": "broker", "instrument_id": "btc", "currency": "USDT", "quantity": "0.1", "cost": "10",
                                "market_value": "10", "price": "100", "valuation_source": "manual",
                                "valuation_status": "current", "valuation_date": "2026-10-05"}]}

    def assert_native_unchanged(self, state):
        result = services.market_valuations(state)
        self.assertEqual(result["events"], state["events"])
        expected = state["valuations"][0]
        self.assertEqual({key: result["valuations"][0][key] for key in expected}, expected)
        self.assertIsNone(result["portfolio_history"]["points"][-1]["total_usd"])

    def test_yahoo_stale_quote_keeps_last_price_and_timestamp(self):
        state = self.fixture()
        state["instruments"][0]["listings"][0]["exchange"] = "yahoo"
        quote = Quote("BTCUSDT", Decimal("120"), "USDT", datetime(2026, 11, 9, tzinfo=UTC), True)
        with patch("miniapp.yahoo_quotes.get_cached_quote", return_value=quote):
            row = services.market_valuations(state)["valuations"][0]
        self.assertEqual(row["valuation_status"], "stale")
        self.assertEqual(row["price"], "120")
        self.assertEqual(row["quote_as_of"], quote.as_of.isoformat())

    def test_yahoo_missing_quote_is_explicit_not_zero(self):
        state = self.fixture()
        state["instruments"][0]["listings"][0]["exchange"] = "yahoo"
        state["valuations"][0].update(price=None, market_value=None)
        with patch("miniapp.yahoo_quotes.get_cached_quote", side_effect=YahooQuoteError("offline")):
            row = services.market_valuations(state)["valuations"][0]
        self.assertEqual(row["valuation_status"], "missing")
        self.assertEqual(row["quote_status"], "unavailable")
        self.assertIsNone(row["price"])

    def test_yahoo_currency_mismatch_does_not_replace_native_value(self):
        state = self.fixture()
        state["instruments"][0]["listings"][0]["exchange"] = "yahoo"
        quote = Quote("BTCUSDT", Decimal("250"), "EUR", datetime(2026, 11, 10, tzinfo=UTC))
        with patch("miniapp.yahoo_quotes.get_cached_quote", return_value=quote):
            row = services.market_valuations(state)["valuations"][0]
        self.assertEqual(row["price"], "100")
        self.assertEqual(row["quote_status"], "unavailable")

    def test_live_quote_updates_value_not_trade_price_or_cached_ledger(self):
        state = self.fixture()
        original = deepcopy(state)
        with patch("investments.binance.ticker", return_value={"price": "250.12", "quote_asset": "USDT", "as_of": "2026-11-05T00:01:00+00:00", "stale": False}):
            result = services.market_valuations(state)
        self.assertEqual(result["valuations"][0]["market_value"], "25.012")
        self.assertEqual(result["valuations"][0]["price"], "250.12")
        self.assertEqual(result["valuations"][0]["cost"], "10")
        self.assertEqual(result["events"], original["events"])
        self.assertEqual(state, original)

    def test_quote_overlay_does_not_copy_the_read_only_event_archive(self):
        class ReadOnlyEvents(list):
            def __deepcopy__(self, memo):
                raise AssertionError("The quote overlay must not clone the ledger")

        state = self.fixture()
        state["events"] = ReadOnlyEvents(state["events"])
        with patch("investments.binance.ticker", return_value={"price": "200", "quote_asset": "USDT", "as_of": "2026-11-05T00:00:00Z"}):
            result = services.market_valuations(state)
        self.assertEqual(result["events"], state["events"])
        self.assertEqual(result["valuations"][0]["market_value"], "20.0")
        self.assertEqual(state["valuations"][0]["market_value"], "10")

    def test_refresh_uses_new_quote_and_preserves_history(self):
        state = self.fixture()
        with patch("investments.binance.ticker", side_effect=[
            {"price": "250", "quote_asset": "USDT", "as_of": "2026-11-05T00:00:00Z", "stale": False},
            {"price": "300", "quote_asset": "USDT", "as_of": "2026-11-05T00:01:00Z", "stale": False},
        ]):
            first = services.market_valuations(state)
            second = services.market_valuations(state)
        self.assertEqual(first["valuations"][0]["market_value"], "25.0")
        self.assertEqual(second["valuations"][0]["market_value"], "30.0")
        self.assertEqual(first["events"], second["events"])

    def test_partial_history_cooldown_does_not_cache_an_outage_for_hours(self):
        missing = {"points": [], "gaps": [{"reason": "history_unavailable"}]}
        with patch("investments.portfolio_history.historical_portfolio", return_value=missing), \
                patch("django.core.cache.cache.set") as store:
            self.assertEqual(services.market_valuations({})["portfolio_history"], missing)
        store.assert_called_once()
        self.assertLessEqual(store.call_args.args[2], 30)

    def test_provider_failure_never_presents_saved_price_as_current(self):
        state = self.fixture()
        with patch("investments.binance.ticker", side_effect=ValueError("offline")):
            result = services.market_valuations(state)
        self.assertEqual(result["valuations"][0]["valuation_status"], "stale")
        self.assertEqual(result["events"], state["events"])

    def test_wrong_quote_currency_cannot_be_used_as_native_price(self):
        with patch("investments.binance.ticker", return_value={"price": "250", "quote_asset": "EUR", "as_of": "2026-11-05T00:00:00Z", "stale": False}):
            result = services.market_valuations(self.fixture())
        self.assertNotEqual(result["valuations"][0]["valuation_status"], "current")
        self.assertEqual(result["valuations"][0]["price"], "100")

    def test_manual_instruments_do_not_call_binance(self):
        state = self.fixture()
        state["instruments"][0]["listings"][0]["exchange"] = "Other"
        with patch("investments.binance.ticker") as ticker:
            self.assert_native_unchanged(state)
        ticker.assert_not_called()

    def test_legacy_listing_metadata_does_not_break_state(self):
        state = self.fixture()
        state['instruments'][0]['listings'] = {'legacy_ticker': 'BTC'}
        with patch('investments.binance.ticker') as quote:
            self.assert_native_unchanged(state)
        quote.assert_not_called()

    def test_quote_currency_must_match_position_currency(self):
        state = self.fixture()
        state['valuations'][0]['currency'] = 'EUR'
        with patch('investments.binance.ticker') as quote:
            self.assert_native_unchanged(state)
        quote.assert_not_called()
