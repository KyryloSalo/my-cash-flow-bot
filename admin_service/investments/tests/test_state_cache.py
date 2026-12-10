"""Real PostgreSQL regressions for revision-bound HTTP projection caching."""
import json
from datetime import date
from decimal import Decimal
from unittest.mock import patch

from django.test import RequestFactory, TestCase

from investments import services, views
from investments.engine import DomainError
from investments.models import Instrument, InvestmentAccount, InvestmentScope
from investments.snapshots import projection_cache
from investments.tests.finance_fixtures import ensure_finance_schema
from users.models import TelegramUser


class StateCacheTests(TestCase):
    @classmethod
    def setUpClass(cls):
        ensure_finance_schema()
        super().setUpClass()

    def setUp(self):
        projection_cache.clear()
        self.addCleanup(projection_cache.clear)
        self.user = TelegramUser.objects.create(tg_user_id=795001, base_currency="UAH", lang="uk")
        self.scope = InvestmentScope.objects.create(owner_user_id=self.user.pk)
        self.account = InvestmentAccount.objects.create(
            scope=self.scope, owner_user_id=self.user.pk, name="Cache broker",
            cash_mode="complete", opening_cash=[{"date": "2025-01-01", "currency": "UAH", "amount": "1000"}],
        )
        self.instrument = Instrument.objects.create(
            scope=self.scope, owner_user_id=self.user.pk, name="Stock", asset_type="stock",
        )
        self.factory = RequestFactory()

    def read(self, query=None):
        with patch.object(views, "_access", return_value=self.user), patch.object(views, "_family_scope", return_value=None):
            response = views.state(self.factory.get("/app/api/investments/state/", query or {}))
        self.assertEqual(response.status_code, 200)
        self.assertIn("no-store", response["Cache-Control"])
        return json.loads(response.content)

    def test_repeated_http_state_does_not_replay_an_unchanged_revision(self):
        with patch.object(services, "_replay", wraps=services._replay) as replay:
            first = self.read()
            second = self.read()
        self.assertEqual(first, second)
        self.assertEqual(replay.call_count, 1)

    def test_archived_broker_history_replays_opening_cash_without_exposing_active_account(self):
        account_id = str(self.account.pk)
        for key, command in (
            ("empty", {"action": "event", "data": {"kind": "withdrawal", "account_id": account_id,
                "trade_date": "2025-01-04", "currency": "UAH", "amount": "1000", "source_account_id": None}}),
            ("archive", {"action": "archive", "data": {"account_id": account_id}}),
        ):
            services.commit(self.user.pk, services.prepare(self.user.pk, command), idempotency_key=key)
        with patch("investments.services.timezone.localdate", return_value=date(2025, 1, 4)), \
             patch("investments.portfolio_history.httpx.Client") as client:
            client.return_value.__enter__.return_value.get.side_effect = OSError("offline test fixture")
            result = self.read()
        self.assertEqual(result["accounts"], [])
        self.assertNotIn("archived_accounts", result)
        points = {row["date"]: row for row in result["portfolio_history"]["points"]}
        before = points["2025-01-03"]["cash_valuations"]
        self.assertEqual([(r["account_id"], Decimal(r["market_value"])) for r in before], [(account_id, Decimal("1000"))])
        self.assertEqual(Decimal(points["2025-01-04"]["cash_total_usd"]), Decimal("0"))

    def test_financial_commit_invalidates_cached_projection_and_preserves_exact_readback(self):
        self.read()
        command = {"action": "event", "data": {
            "kind": "buy", "account_id": str(self.account.pk), "instrument_id": str(self.instrument.pk),
            "trade_date": "2025-01-02", "quantity": "1.25", "price": "40", "currency": "UAH",
        }}
        draft = services.prepare(self.user.pk, command)
        services.commit(self.user.pk, draft, idempotency_key="cache-buy")
        updated = self.read()
        self.assertEqual(updated["revision"], 1)
        self.assertEqual(updated["positions"][0]["quantity"], "1.25")
        self.assertEqual(Decimal(updated["cash"][str(self.account.pk)]["UAH"]), Decimal("950"))
        self.assertEqual(len(updated["events"]), 1)

    def test_personal_cache_does_not_cross_user_identity(self):
        own = self.read()
        stranger = TelegramUser.objects.create(tg_user_id=795002, base_currency="UAH", lang="uk")
        with patch.object(views, "_access", return_value=stranger), patch.object(views, "_family_scope", return_value=None):
            response = views.state(self.factory.get("/app/api/investments/state/"))
        self.assertEqual(response.status_code, 200)
        other = json.loads(response.content)
        self.assertTrue(own["accounts"])
        self.assertEqual(other["accounts"], [])
        self.assertEqual(other["events"], [])

    def test_access_is_checked_before_using_a_warm_projection(self):
        self.read()
        with patch("investments.services._assert_access", side_effect=DomainError("forbidden", "Removed access")), \
             patch("investments.views._access", return_value=self.user), \
             patch("investments.views._family_scope", return_value=None):
            response = views.state(self.factory.get("/app/api/investments/state/"))
        self.assertEqual(response.status_code, 400)
        self.assertEqual(json.loads(response.content)["error"]["code"], "forbidden")

    def test_pending_historical_rates_are_never_frozen_in_cache(self):
        from investments.models import InvestmentEvent
        self.account.opening_cash.append({"date": "2025-01-01", "currency": "USD", "amount": "100"})
        self.account.save(update_fields=["opening_cash"])
        InvestmentEvent.objects.create(scope=self.scope, account=self.account, owner_user_id=self.user.pk,
            kind="buy", trade_date="2025-01-02", payload={"instrument_id": str(self.instrument.pk),
                "currency": "USD", "quantity": "1", "price": "2"})
        with patch("investments.services._replay", wraps=services._replay) as replay:
            pending = self.read()
            self.read()
        self.assertIn("missing_rate", [warning["code"] for warning in pending["warnings"]])
        self.assertEqual(replay.call_count, 2)

    def test_mutating_a_returned_snapshot_does_not_mutate_cached_bytes(self):
        first = services.state(self.user.pk, cached=True)
        first["accounts"][0]["name"] = "Not persisted"
        second = services.state(self.user.pk, cached=True)
        self.assertEqual(second["accounts"][0]["name"], self.account.name)

    def test_first_page_is_bounded_and_later_pages_retain_all_events_and_lots(self):
        from investments.models import InvestmentEvent
        InvestmentEvent.objects.bulk_create([
            InvestmentEvent(scope=self.scope, account=self.account, owner_user_id=self.user.pk,
                kind="buy", trade_date="2025-01-02", sequence=index,
                payload={"instrument_id": str(self.instrument.pk), "currency": "UAH", "quantity": "1", "price": "1"})
            for index in range(121)
        ])
        first = self.read({"page": "1", "page_size": "50"})
        second = self.read({"page": "2", "page_size": "50"})
        last = self.read({"page": "3", "page_size": "50"})
        self.assertEqual([len(row["events"]) for row in (first, second, last)], [50, 50, 21])
        ids = [row["id"] for page in (first, second, last) for row in page["events"]]
        self.assertEqual(len(set(ids)), 121)
        self.assertEqual(first["event_page"]["total"], 121)
        self.assertTrue(first["event_page"]["has_more"])
        self.assertFalse(last["event_page"]["has_more"])
        self.assertEqual(len(first["replay"]["events"]), 50)
        self.assertEqual(first["replay"]["lots"], [])
        self.assertNotIn("cash_movements", first["replay"])
        self.assertEqual(first["positions"][0]["quantity"], "121")
        full = self.read()
        self.assertEqual(len(full["events"]), 121)
        self.assertEqual(len(full["replay"]["lots"]), 121)
