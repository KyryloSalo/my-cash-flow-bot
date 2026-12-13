"""Django RequestFactory contract with isolated synthetic service/provider seams."""
import json
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from django.apps import AppConfig
import importlib
from django.conf import settings
if not settings.configured:
    settings.configure(SECRET_KEY="synthetic-test-only", USE_TZ=True,
        INSTALLED_APPS=["django.contrib.auth", "django.contrib.contenttypes", "investments", AppConfig("miniapp", importlib.import_module("miniapp")), "users"],
        DATABASES={"default": {"ENGINE": "django.db.backends.sqlite3", "NAME": ":memory:"}})
import django
django.setup()
from django.test import RequestFactory, SimpleTestCase
from investments import services, views, state_cache
from investments.money import DomainError

class WarmStateViewTests(SimpleTestCase):
    def setUp(self):
        self.actor = SimpleNamespace(pk=11, created_at="identity-one")
        self.scope = SimpleNamespace(pk="scope-one", revision=1)
        self.projection = {"revision": 1, "warnings": [], "ledger_accounts": []}
        self.access = self.enterContext(patch.object(views, "_access", return_value=self.actor))
        self.family = self.enterContext(patch.object(views, "_family_scope", return_value=None))
        self.enterContext(patch.object(services, "_scope", side_effect=lambda *a: self.scope))
        self.assert_access = self.enterContext(patch.object(services, "_assert_access"))
        self.base = self.enterContext(patch.object(services, "state", side_effect=lambda *a, **k: dict(self.projection)))
        self.real_market = services.market_valuations
        self.market = self.enterContext(patch.object(services, "market_valuations", side_effect=lambda p: {**p, "quote_as_of": "synthetic"}))
        self.enterContext(patch.object(state_cache, "warm_cache", state_cache.WarmStateCache()))

    def request(self, query=""):
        request = RequestFactory().get("/state" + query)
        request.session = SimpleNamespace(session_key="session-one")
        return request

    def test_reopen_avoids_heavy_overlay_not_live_authorization(self):
        for _ in range(3):
            response = views.state(self.request())
            self.assertEqual(response.status_code, 200)
            self.assertIn("no-store", response["Cache-Control"])
        self.assertEqual(self.market.call_count, 1)
        self.assertEqual(self.base.call_count, 3)
        self.assertGreaterEqual(self.access.call_count, 3)

    def test_access_revoked_while_building_never_returns_payload(self):
        from django.http import HttpResponse
        def build(p):
            self.access.return_value = HttpResponse(status=403)
            return p
        self.market.side_effect = build
        self.assertEqual(views.state(self.request()).status_code, 403)

    def test_scope_switched_while_building_never_returns_payload(self):
        def build(p):
            self.family.return_value = 22
            return p
        self.market.side_effect = build
        response = views.state(self.request())
        self.assertEqual(response.status_code, 400)
        self.assertEqual(json.loads(response.content)["error"]["code"], "scope_changed")

    def test_blocked_access_on_reopen_does_not_serve_warm_payload(self):
        from django.http import HttpResponse
        views.state(self.request())
        self.access.return_value = HttpResponse(status=403)
        self.assertEqual(views.state(self.request()).status_code, 403)
        self.assertEqual(self.market.call_count, 1)

    def test_revoked_family_member_on_reopen_is_checked(self):
        self.family.return_value = 22
        views.state(self.request())
        self.assert_access.side_effect = DomainError("forbidden", "removed")
        response = views.state(self.request())
        self.assertEqual(response.status_code, 400)
        self.assertEqual(json.loads(response.content)["error"]["code"], "forbidden")
        self.assertEqual(self.market.call_count, 1)

    def test_revision_change_invalidates_warm_projection(self):
        views.state(self.request())
        self.scope = SimpleNamespace(pk="scope-one", revision=2)
        self.projection["revision"] = 2
        response = views.state(self.request())
        self.assertEqual(json.loads(response.content)["revision"], 2)
        self.assertEqual(self.market.call_count, 2)

    def test_write_during_overlay_fails_closed(self):
        def build(p):
            self.scope = SimpleNamespace(pk="scope-one", revision=2)
            return p
        self.market.side_effect = build
        self.assertEqual(views.state(self.request()).status_code, 400)
        self.assertEqual(len(state_cache.warm_cache.entries), 0)

    def test_identity_session_scope_and_ledger_are_isolated(self):
        views.state(self.request())
        self.actor = SimpleNamespace(pk=12, created_at="identity-two")
        self.access.return_value = self.actor
        views.state(self.request())
        self.actor = SimpleNamespace(pk=12, created_at="identity-three")
        self.access.return_value = self.actor
        views.state(self.request())
        request = self.request()
        request.session.session_key = "session-two"
        views.state(request)
        self.family.return_value = 22
        self.scope = SimpleNamespace(pk="scope-family", revision=1)
        views.state(self.request())
        self.projection["ledger_accounts"] = [{"id": "new-live-ledger"}]
        views.state(self.request())
        self.assertEqual(self.market.call_count, 6)

    def test_missing_session_bypasses_cache(self):
        request = self.request()
        del request.session
        views.state(request)
        views.state(request)
        self.assertEqual(self.market.call_count, 2)

    def test_refresh_flags_cannot_bypass_quote_cooldown(self):
        views.state(self.request())
        views.state(self.request("?force=1&refresh=1"))
        self.assertEqual(self.market.call_count, 1)


    def test_actual_market_overlay_quotes_once_until_ttl(self):
        from datetime import datetime, UTC
        from decimal import Decimal
        from miniapp.yahoo_quotes import Quote
        now = [0]
        state_cache.warm_cache = state_cache.WarmStateCache(clock=lambda: now[0])
        self.market.side_effect = self.real_market
        self.projection.update({
            "instruments": [{"id": "aapl", "listings": [{"exchange": "yahoo", "ticker": "AAPL", "currency": "USD"}]}],
            "valuations": [{"account_id": "broker", "instrument_id": "aapl", "quantity": "2", "currency": "USD"}],
        })
        self.enterContext(patch("investments.portfolio_usd.usd_overlay", side_effect=lambda p: p))
        self.enterContext(patch("investments.portfolio_history.historical_portfolio", return_value={"points": [], "gaps": []}))
        self.enterContext(patch("investments.portfolio_history.intraday_portfolio", return_value={"points": []}))
        self.enterContext(patch("investments.dashboard_periods.dashboard_periods", return_value={}))
        self.enterContext(patch("investments.asset_history.asset_price_histories", return_value={}))
        self.enterContext(patch("investments.chart_trades.chart_trades", return_value=[]))
        provider = self.enterContext(patch("miniapp.yahoo_quotes.get_cached_quote", return_value=Quote("AAPL", Decimal("25"), "USD", datetime(2026, 12, 13, tzinfo=UTC))))
        for _ in range(5):
            response = views.state(self.request())
            self.assertEqual(response.status_code, 200)
            self.assertEqual(json.loads(response.content)["valuations"][0]["market_value"], "50")
        self.assertEqual(provider.call_count, 1)
        now[0] = state_cache.TTL_SECONDS
        self.assertEqual(views.state(self.request()).status_code, 200)
        self.assertEqual(provider.call_count, 2)
        print("WARM_STATE_QUOTE_SEAM reads_before_expiry=5 yahoo_quote_calls_before_expiry=1 calls_after_expiry=2 real_market_overlay=true network=false")

    def test_synthetic_django_reopen_performance(self):
        import time
        import statistics
        self.projection["events"] = [{"id": str(i), "value": "123.45"} for i in range(1000)]
        def synthetic_provider(p):
            time.sleep(.02)
            return {**p, "portfolio_history": {"points": [{"date": "2026-12-13", "total_usd": 42}]}}
        self.market.side_effect = synthetic_provider
        start = time.perf_counter()
        views.state(self.request())
        cold = (time.perf_counter() - start) * 1000
        samples = []
        for _ in range(60):
            start = time.perf_counter()
            self.assertEqual(views.state(self.request()).status_code, 200)
            samples.append((time.perf_counter() - start) * 1000)
        p95 = sorted(samples)[56]
        self.assertEqual(self.market.call_count, 1)
        self.assertEqual(self.base.call_count, 61)
        print(f"WARM_STATE_SYNTHETIC events=1000 reads=61 provider_overlay_calls={self.market.call_count} cold_ms={cold:.3f} warm_median_ms={statistics.median(samples):.3f} warm_p95_ms={p95:.3f} db=mocked provider_delay_ms=20")
