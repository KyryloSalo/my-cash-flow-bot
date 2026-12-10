"""Synthetic HTTP/SQL ownership fixtures, not tax-law validation fixtures."""
import json
from decimal import Decimal
from unittest.mock import patch

from django.db import connection
from django.test import RequestFactory, TestCase, override_settings

from investments import views
from investments.services import commit, prepare, state
from investments.tests.finance_fixtures import ensure_finance_schema
from users.models import TelegramUser


@override_settings(INVESTMENTS_TAX_INTERNAL_ENABLED=True)
class TaxOwnershipTests(TestCase):
    @classmethod
    def setUpClass(cls):
        ensure_finance_schema()
        super().setUpClass()

    def setUp(self):
        self.factory = RequestFactory()
        self.alice = TelegramUser.objects.create(tg_user_id=70111001)
        self.bob = TelegramUser.objects.create(tg_user_id=70111002)
        self.number = 0
        self.private_account, _ = self.history(self.alice, None, "Private A", "110")
        private_cash = state(self.alice.pk)["cash"][self.private_account]["UAH"]
        self.add(self.alice, None, "event", {"kind": "withdrawal", "account_id": self.private_account,
                 "trade_date": "2025-01-04", "currency": "UAH", "amount": private_cash})
        self.add(self.alice, None, "archive", {"account_id": self.private_account})
        self.family_id = 91
        with connection.cursor() as cursor:
            cursor.execute("INSERT INTO families (id,name,owner_user_id,status,created_at,updated_at) VALUES (%s,%s,%s,'active',NOW(),NOW())", [self.family_id, "Synthetic family", self.alice.pk])
            for actor, role in [(self.alice, "owner"), (self.bob, "member")]:
                cursor.execute("INSERT INTO family_members (family_id,user_id,role,status,created_at,updated_at) VALUES (%s,%s,%s,'active',NOW(),NOW())", [self.family_id, actor.pk, role])
        self.family_account, instrument = self.history(self.alice, self.family_id, "Family A", "120")
        self.spouse_account, _ = self.history(self.bob, self.family_id, "Family B", "1100", instrument)

    def add(self, actor, family, action, data):
        self.number += 1
        draft = prepare(actor.pk, {"action": action, "data": data}, family_id=family)
        return commit(actor.pk, draft, idempotency_key=f"tax-owner-{self.number}", family_id=family)

    def history(self, actor, family, name, sale_price, instrument=None):
        self.add(actor, family, "account", {"name": name, "cash_mode": "complete", "opening_cash": [{"date": "2025-01-01", "currency": "UAH", "amount": "1000"}]})
        account = next(row["id"] for row in state(actor.pk, family_id=family)["accounts"] if row["name"] == name)
        if instrument is None:
            self.add(actor, family, "instrument", {"name": name + " stock", "isin": "US0000000001", "ticker": "SYNTH", "currency": "UAH", "asset_type": "stock", "domicile": "US", "tax_classification": "ordinary-stock"})
            instrument = state(actor.pk, family_id=family)["instruments"][0]["id"]
        for kind, day, price in [("buy", "2025-01-02", "100"), ("sell", "2025-01-03", sale_price)]:
            self.add(actor, family, "event", {"kind": kind, "account_id": account, "instrument_id": instrument, "trade_date": day, "currency": "UAH", "quantity": "1", "price": price})
        return account, instrument

    def tax_response(self, actor):
        request = self.factory.post("/app/api/investments/tax-preview/", data=json.dumps({"year": 2025, "history_confirmed": True, "profile": {"residency": "UA"}}), content_type="application/json")
        with patch.object(views, "_access", return_value=actor):
            return views.tax_preview(request)

    def tax_preview(self, actor):
        response = self.tax_response(actor)
        self.assertEqual(response.status_code, 200, response.content.decode())
        return json.loads(response.content)

    def test_conflicting_legacy_event_owner_requires_review_without_reassignment(self):
        from investments.models import InvestmentEvent
        event = InvestmentEvent.objects.get(account_id=self.family_account, kind="sell")
        event.owner_user_id = self.bob.pk
        event.save(update_fields=["owner_user_id"])
        response = self.tax_response(self.alice)
        self.assertEqual(response.status_code, 400)
        self.assertEqual(json.loads(response.content)["error"]["code"], "ownership_review_required")
        event.refresh_from_db()
        self.assertEqual(event.owner_user_id, self.bob.pk)

    def test_unknown_legacy_family_owner_is_not_silently_omitted_or_assigned(self):
        from investments.models import InvestmentAccount, InvestmentEvent
        InvestmentAccount.objects.filter(pk=self.family_account).update(owner_user_id=0)
        InvestmentEvent.objects.filter(account_id=self.family_account).update(owner_user_id=0)
        response = self.tax_response(self.alice)
        self.assertEqual(response.status_code, 400)
        self.assertEqual(json.loads(response.content)["error"]["code"], "ownership_review_required")
        self.assertEqual(InvestmentAccount.objects.get(pk=self.family_account).owner_user_id, 0)

    def report_body(self, actor):
        preview = self.tax_preview(actor)
        return {"year": 2025, "mode": "investment_data", "confirmed": True, "history_confirmed": True,
                "revision": preview["revision"], "source_revisions": preview["source_revisions"],
                "profile": {"name": "ALICE_PRIVATE" if actor == self.alice else "BOB_PRIVATE",
                            "tax_id": "1111111111" if actor == self.alice else "2222222222", "residency": "UA"}}

    def test_malformed_frozen_rate_requires_review_instead_of_server_error(self):
        from investments.models import InvestmentEvent
        sale = InvestmentEvent.objects.get(account_id=self.family_account, kind="sell")
        sale.payload["currency"] = "USD"
        sale.payload["rate_snapshots"] = [{"currency": "USD", "value": "40"}]
        sale.save(update_fields=["payload"])
        response = self.tax_response(self.alice)
        self.assertEqual(response.status_code, 400)
        self.assertEqual(json.loads(response.content)["error"]["code"], "invalid_rate_snapshot")

    def test_revoked_family_history_cannot_turn_into_a_complete_personal_report(self):
        from investments.models import InvestmentArtifact
        self.assertEqual(Decimal(self.tax_preview(self.alice)["calculation"]["sales_result"]), Decimal("30"))
        with connection.cursor() as cursor:
            cursor.execute("UPDATE family_members SET status='left',left_at=NOW() WHERE family_id=%s AND user_id=%s", [self.family_id, self.alice.pk])
        response = self.tax_response(self.alice)
        self.assertEqual(response.status_code, 400)
        self.assertIn(json.loads(response.content)["error"]["code"], {"source_access_incomplete", "forbidden"})
        self.assertFalse(InvestmentArtifact.objects.exists())

    def create_report(self, actor, body):
        request = self.factory.post("/app/api/investments/report/", data=json.dumps(body), content_type="application/json")
        with patch.object(views, "_access", return_value=actor):
            return views.report_create(request)

    def test_family_revision_change_rejects_old_preview_without_creating_file(self):
        from investments.models import InvestmentArtifact
        body = self.report_body(self.alice)
        self.add(self.alice, self.family_id, "event", {"kind": "deposit", "account_id": self.family_account, "trade_date": "2025-01-04", "currency": "UAH", "amount": "1"})
        self.assertEqual(body["revision"], self.tax_preview(self.alice)["revision"])
        response = self.create_report(self.alice, body)
        self.assertEqual(response.status_code, 400)
        self.assertEqual(json.loads(response.content)["error"]["code"], "revision_conflict")
        self.assertFalse(InvestmentArtifact.objects.exists())

    def test_profile_and_report_file_stay_private_inside_family(self):
        from investments.models import InvestmentArtifact
        for actor, name, tax_id in [(self.alice, "ALICE_PRIVATE", "1111111111"), (self.bob, "BOB_PRIVATE", "2222222222")]:
            self.add(actor, self.family_id, "profile", {"tax_year": 2025, "residency": "UA", "fields": {"name": name, "tax_id": tax_id}})
        own_profile = json.dumps(state(self.alice.pk, family_id=self.family_id)["profiles"])
        self.assertIn("ALICE_PRIVATE", own_profile)
        self.assertNotIn("BOB_PRIVATE", own_profile)
        response = self.create_report(self.alice, self.report_body(self.alice))
        self.assertEqual(response.status_code, 200, response.content.decode())
        artifact = InvestmentArtifact.objects.get()
        self.assertTrue(artifact.private)
        self.assertIsNone(artifact.family_id)
        self.assertEqual(artifact.owner_tg_user_id, self.alice.tg_user_id)
        self.assertEqual(Decimal(artifact.snapshot["calculation"]["sales_result"]), Decimal("30"))
        self.assertNotIn("BOB_PRIVATE", json.dumps(artifact.snapshot))
        for actor, expected in [(self.alice, 200), (self.bob, 404)]:
            with patch.object(views, "_access", return_value=actor):
                download = views.artifact_download(self.factory.get("/app/artifact/"), artifact.pk)
            self.assertEqual(download.status_code, expected)
        response = self.create_report(self.bob, self.report_body(self.bob))
        self.assertEqual(response.status_code, 200, response.content.decode())
        bob_file = InvestmentArtifact.objects.get(owner_tg_user_id=self.bob.tg_user_id)
        self.assertEqual(Decimal(bob_file.snapshot["calculation"]["sales_result"]), Decimal("1000"))
        self.assertNotIn("ALICE_PRIVATE", json.dumps(bob_file.snapshot))
        with patch.object(views, "_access", return_value=self.alice):
            denied = views.artifact_download(self.factory.get("/app/artifact/"), bob_file.pk)
        self.assertEqual(denied.status_code, 404)

    def test_tax_preview_includes_own_family_and_archived_private_history(self):
        result = self.tax_preview(self.alice)
        self.assertIsNotNone(result["calculation"]["sales_result"], json.dumps(result))
        self.assertEqual(Decimal(result["calculation"]["sales_result"]), Decimal("10") + Decimal("20"))

    def test_spouse_uses_shared_instrument_definition_but_only_own_trades(self):
        result = self.tax_preview(self.bob)
        self.assertIsNotNone(result["calculation"]["sales_result"], json.dumps(result))
        self.assertEqual(Decimal(result["calculation"]["sales_result"]), Decimal("1000"))

    def test_tax_source_keeps_valid_trade_date_opening_cash_schema(self):
        from investments.models import InvestmentAccount
        account = InvestmentAccount.objects.get(pk=self.family_account)
        account.opening_cash = [{"trade_date": "2025-01-01", "currency": "UAH", "amount": "1000"}]
        account.save(update_fields=["opening_cash"])
        self.assertEqual(Decimal(self.tax_preview(self.alice)["calculation"]["sales_result"]), Decimal("30"))

    def test_tax_source_uses_each_owned_events_historical_fx_snapshots(self):
        self.add(self.alice, None, "account", {"name": "FX A", "cash_mode": "complete", "opening_cash": [{"date": "2025-02-01", "currency": "USD", "amount": "1000"}]})
        account = next(row["id"] for row in state(self.alice.pk)["accounts"] if row["name"] == "FX A")
        self.add(self.alice, None, "instrument", {"name": "FX stock", "isin": "US0000000002", "ticker": "FX", "currency": "USD", "asset_type": "stock", "domicile": "US", "tax_classification": "ordinary-stock"})
        instrument = next(row["id"] for row in state(self.alice.pk)["instruments"] if row["name"] == "FX stock")
        for kind, day, price, rate in [("buy", "2025-02-02", "100", "40"), ("sell", "2025-02-03", "110", "41")]:
            snapshot = {"currency": "USD", "requested_date": day, "effective_date": day, "value": rate, "source": "synthetic-fixture", "status": "known"}
            self.add(self.alice, None, "event", {"kind": kind, "account_id": account, "instrument_id": instrument, "trade_date": day, "currency": "USD", "quantity": "1", "price": price, "rate_snapshots": [snapshot]})
        result = self.tax_preview(self.alice)["calculation"]
        expected = Decimal("30") + Decimal("110") * Decimal("41") - Decimal("100") * Decimal("40")
        self.assertIsNotNone(result["sales_result"], json.dumps(result))
        self.assertEqual(Decimal(result["sales_result"]), expected)
        from investments.models import InvestmentArtifact, InvestmentEvent
        buy = InvestmentEvent.objects.get(account_id=account, kind="buy")
        conflicting = {**buy.payload["rate_snapshots"][0], "value": "42"}
        buy.payload["rate_snapshots"].append(conflicting)
        buy.save(update_fields=["payload"])
        request = self.factory.post("/app/api/investments/tax-preview/", data=json.dumps({"year": 2025}), content_type="application/json")
        with patch.object(views, "_access", return_value=self.alice):
            rejected = views.tax_preview(request)
        self.assertEqual(rejected.status_code, 400)
        self.assertEqual(json.loads(rejected.content)["error"]["code"], "ambiguous_historical_fx")
        self.assertFalse(InvestmentArtifact.objects.exists())
