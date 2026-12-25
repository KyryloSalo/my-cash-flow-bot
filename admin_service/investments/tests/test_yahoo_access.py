"""Quote routes use the MiniApp read policy before contacting the provider or cache."""
from datetime import timedelta
from decimal import Decimal
from unittest.mock import patch
from uuid import uuid4

import httpx
from django.test import RequestFactory, TestCase, override_settings
from investments.models import InvestmentScope
from django.urls import reverse
from django.utils import timezone

from investments.portfolio_history import provider_history
from investments.tests.finance_fixtures import ensure_finance_schema
from miniapp.models import YahooQuoteCache
from miniapp.yahoo_quotes import CACHE_TTL, Quote, YahooQuoteError
from subscriptions.models import Subscription
from users.models import TelegramUser


@override_settings(INVESTMENTS_CANARY_ENABLED=True, INVESTMENTS_CANARY_TELEGRAM_IDS=[991178, 991179])
class YahooAccessTests(TestCase):
    @classmethod
    def setUpClass(cls):
        ensure_finance_schema()
        super().setUpClass()

    def setUp(self):
        # Only the test runner's disposable Redis is used; isolate counters per case.
        prefix = patch("miniapp.yahoo_quotes.YAHOO_GUARD_PREFIX", f"test-yahoo:{uuid4()}", create=True)
        prefix.start()
        self.addCleanup(prefix.stop)
        # A 429 from another case must not pre-empt this case's first history request.
        history = patch("investments.market_history_cache.PREFIX", f"test-history:{uuid4()}")
        history.start()
        self.addCleanup(history.stop)

    def login(self, *, active=False):
        user = TelegramUser.objects.create(
            tg_user_id=991178, lang="uk", base_currency="UAH", onboarding_completed=True,
        )
        if active:
            now = timezone.now()
            Subscription.objects.create(
                user=user, status="active", source="system", started_at=now,
                expires_at=now + timedelta(days=7),
            )
        from django.conf import settings
        from django.contrib.sessions.middleware import SessionMiddleware
        from django.http import HttpResponse
        from miniapp.auth import BROWSER_AUTH_MODE, login_session
        request = RequestFactory().get("/app/")
        SessionMiddleware(lambda request: HttpResponse()).process_request(request)
        login_session(request, user, auth_mode=BROWSER_AUTH_MODE)
        request.session.save()
        self.client.cookies[settings.SESSION_COOKIE_NAME] = request.session.session_key
        InvestmentScope.objects.create(owner_user_id=user.pk, is_demo=True)

    def assert_denied(self, status, code):
        quote = Quote("AAPL", Decimal("125.50"), "USD", timezone.now())
        with patch("miniapp.yahoo_quotes.fetch_yahoo_quote", return_value=quote) as provider:
            for route, param in (("investment-yahoo-search", "q"), ("investment-yahoo-price", "symbol")):
                with self.subTest(route=route):
                    response = self.client.get(reverse(f"miniapp:{route}"), {param: "AAPL"})
                    self.assertEqual(response.status_code, status)
                    self.assertEqual(response.json()["error"]["code"], code)
            provider.assert_not_called()
        self.assertFalse(YahooQuoteCache.objects.filter(symbol="AAPL").exists())

    def test_anonymous_requests_do_not_use_provider_or_populate_cache(self):
        self.assert_denied(403, "investments_canary_denied")

    def test_blocked_session_does_not_use_provider_or_populate_cache(self):
        self.login()
        self.assert_denied(403, "access_blocked")

    def test_allowed_session_preserves_existing_quote_contract_and_cache(self):
        self.login(active=True)
        quote = Quote("AAPL", Decimal("125.50"), "USD", timezone.now())
        with patch("miniapp.yahoo_quotes.fetch_yahoo_quote", return_value=quote) as provider:
            search = self.client.get(reverse("miniapp:investment-yahoo-search"), {"q": " aapl "})
            self.assertEqual(search.status_code, 200)
            self.assertEqual(search.json()["total"], 1)
            price = self.client.get(reverse("miniapp:investment-yahoo-price"), {"symbol": "AAPL"})
            self.assertEqual(price.status_code, 200)
            self.assertEqual(price.json()["status"], "fresh")
            provider.assert_called_once()
        match = search.json()["matches"][0]
        for item in (match, price.json()):
            self.assertEqual(item["symbol"], "AAPL")
            self.assertEqual(Decimal(item["price"]), quote.price)
            self.assertEqual(item["currency"], quote.currency)
            self.assertFalse(item["stale"])
        cached = YahooQuoteCache.objects.get(symbol="AAPL")
        self.assertEqual(cached.price, quote.price)

    def test_suggestion_search_requires_access_and_returns_metadata_without_ledger_writes(self):
        url = reverse("miniapp:investment-yahoo-suggest")
        result = [{"symbol": "SPY", "name": "S&P 500 ETF", "asset_type": "etf", "exchange": "NYSEArca"}]
        with patch("investments.views.cached_yahoo_search", return_value=result) as provider:
            self.assertEqual(self.client.get(url, {"q": "SPY"}).status_code, 403)
            provider.assert_not_called()
            self.login(active=True)
            response = self.client.get(url, {"q": "S&P 500"})
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json(), {"matches": result, "total": 1})
            provider.assert_called_once_with("S&P 500")
        self.assertFalse(YahooQuoteCache.objects.exists())

    def test_suggestion_search_shares_user_rate_limit_and_rejects_short_queries(self):
        self.login(active=True)
        url = reverse("miniapp:investment-yahoo-suggest")
        with patch("investments.views.cached_yahoo_search") as provider:
            self.assertEqual(self.client.get(url, {"q": "A"}).status_code, 400)
            with patch("investments.views.quote_retry_after", return_value=7):
                blocked = self.client.get(url, {"q": "Apple"})
            self.assertEqual(blocked.status_code, 429)
            self.assertEqual(blocked["Retry-After"], "7")
            provider.assert_not_called()

    def test_both_routes_share_the_authenticated_request_budget(self):
        self.login(active=True)
        search_url = reverse("miniapp:investment-yahoo-search")
        price_url = reverse("miniapp:investment-yahoo-price")
        with patch("miniapp.yahoo_quotes.QUOTE_REQUEST_LIMIT", 1, create=True), patch(
            "miniapp.yahoo_quotes.fetch_yahoo_quote",
            return_value=Quote("AAPL", Decimal("125.50"), "USD", timezone.now()),
        ) as provider:
            self.assertEqual(self.client.get(search_url, {"q": "AAPL"}).status_code, 200)
            denied = self.client.get(price_url, {"symbol": "MSFT"})
            self.assertEqual(denied.status_code, 429)
            self.assertEqual(denied.json()["error"]["code"], "rate_limited")
            self.assertGreater(int(denied["Retry-After"]), 0)
            provider.assert_called_once()
        self.assertFalse(YahooQuoteCache.objects.filter(symbol="MSFT").exists())

    def test_provider_failure_is_not_retried_through_another_route(self):
        self.login(active=True)
        with patch("miniapp.yahoo_quotes.fetch_yahoo_quote", side_effect=YahooQuoteError("offline")) as provider:
            search = self.client.get(reverse("miniapp:investment-yahoo-search"), {"q": " aapl "})
            price = self.client.get(reverse("miniapp:investment-yahoo-price"), {"symbol": "AAPL"})
            self.assertEqual((search.status_code, price.status_code), (503, 503))
            provider.assert_called_once()
        self.assertFalse(YahooQuoteCache.objects.filter(symbol="AAPL").exists())

    def test_refresh_in_progress_serves_stale_quote_without_another_provider_call(self):
        self.login(active=True)
        now = timezone.now()
        price_url = reverse("miniapp:investment-yahoo-price")
        YahooQuoteCache.objects.create(
            symbol="AAPL", price=Decimal("120"), currency="USD",
            as_of=now - CACHE_TTL, fetched_at=now - CACHE_TTL - timedelta(seconds=1),
        )
        during_refresh = []

        def provider_reply(symbol, *, client=None):
            if not during_refresh:
                during_refresh.append(None)
                during_refresh[0] = self.client.get(price_url, {"symbol": symbol})
            return Quote(symbol, Decimal("125.50"), "USD", now)

        with patch("miniapp.yahoo_quotes.fetch_yahoo_quote", side_effect=provider_reply) as provider:
            refreshed = self.client.get(price_url, {"symbol": "AAPL"})
            self.assertEqual(refreshed.status_code, 200)
            self.assertEqual(refreshed.json()["status"], "fresh")
            waiting = during_refresh[0]
            self.assertEqual(waiting.status_code, 200)
            self.assertEqual(waiting.json()["status"], "stale")
            self.assertEqual(Decimal(waiting.json()["price"]), Decimal("120"))
            provider.assert_called_once()

    def test_crypto_short_ttl_refreshes_a_six_minute_quote_but_stock_default_reuses_it(self):
        from miniapp.yahoo_quotes import get_cached_quote
        now = timezone.now()
        YahooQuoteCache.objects.create(symbol='ETH-USD', price=Decimal('100'), currency='USD',
                                      as_of=now-timedelta(minutes=6), fetched_at=now-timedelta(minutes=6))
        with patch('miniapp.yahoo_quotes._admit_refresh', return_value=True), patch(
                'miniapp.yahoo_quotes.fetch_yahoo_quote',
                return_value=Quote('ETH-USD', Decimal('102'), 'USD', now)) as provider:
            self.assertEqual(get_cached_quote('ETH-USD', cache_model=YahooQuoteCache, now=now).price, Decimal('100'))
            provider.assert_not_called()
            self.assertEqual(get_cached_quote('ETH-USD', cache_model=YahooQuoteCache,
                                              now=now, ttl=timedelta(minutes=5)).price, Decimal('102'))
            provider.assert_called_once()

    def test_distinct_tickers_share_the_provider_refresh_budget(self):
        self.login(active=True)
        price_url = reverse("miniapp:investment-yahoo-price")
        with patch("miniapp.yahoo_quotes.QUOTE_PROVIDER_LIMIT", 1, create=True), patch(
            "miniapp.yahoo_quotes.fetch_yahoo_quote",
            side_effect=lambda symbol, **kwargs: Quote(symbol, Decimal("125.50"), "USD", timezone.now()),
        ) as provider:
            self.assertEqual(self.client.get(price_url, {"symbol": "AAPL"}).status_code, 200)
            self.assertEqual(self.client.get(price_url, {"symbol": "MSFT"}).status_code, 503)
            self.assertEqual(self.client.get(price_url, {"symbol": "AAPL"}).json()["status"], "fresh")
            provider.assert_called_once()

    def test_history_coalesces_inflight_refresh_and_backs_off_after_failure(self):
        entered = []

        def offline(*args, **kwargs):
            if not entered:
                entered.append(True)
                with self.assertRaises(YahooQuoteError):
                    provider_history('yahoo', 'VYDNOHIST')
            raise httpx.ConnectError('synthetic outage')

        with patch('investments.portfolio_history.httpx.Client.get', side_effect=offline) as upstream:
            with self.assertRaises(httpx.ConnectError):
                provider_history('yahoo', 'VYDNOHIST')
            with self.assertRaises(YahooQuoteError):
                provider_history('yahoo', 'VYDNOHIST')
            upstream.assert_called_once()

    def test_quotes_and_history_share_the_provider_budget(self):
        self.login(active=True)
        price_url = reverse('miniapp:investment-yahoo-price')
        with patch('miniapp.yahoo_quotes.QUOTE_PROVIDER_LIMIT', 1), patch(
            'miniapp.yahoo_quotes.fetch_yahoo_quote',
            return_value=Quote('AAPL', Decimal('125.50'), 'USD', timezone.now()),
        ), patch('investments.portfolio_history.httpx.Client.get', side_effect=AssertionError('Upstream called')) as upstream:
            self.assertEqual(self.client.get(price_url, {'symbol': 'AAPL'}).status_code, 200)
            with self.assertRaises(YahooQuoteError):
                provider_history('yahoo', 'VYDNOBUDGET')
            upstream.assert_not_called()
