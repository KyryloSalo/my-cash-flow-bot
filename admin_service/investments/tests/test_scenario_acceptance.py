"""Portable PostgreSQL-backed user scenarios for pending investment evidence IDs."""
from decimal import Decimal

from django.db import connection
from django.test import TestCase

from investments.models import IdempotencyReceipt, ImportBatch, InvestmentEvent
from investments.money import DomainError
from investments.services import commit, prepare, state


class InvestmentScenarioAcceptance(TestCase):
    user = 91001

    def setUp(self):
        self._commit({"action": "account", "data": {"name": "Broker A", "broker": "A", "cash_mode": "incomplete"}}, "account-a")
        self.account_a = state(self.user)["accounts"][0]["id"]
        self._commit({"action": "account", "data": {"name": "Broker B", "broker": "B", "cash_mode": "incomplete"}}, "account-b")
        self.account_b = state(self.user)["accounts"][1]["id"]
        self._commit({"action": "instrument", "data": {"name": "Acme", "asset_type": "stock", "listings": [{"ticker": "ACM", "exchange": "NYSE", "currency": "USD"}, {"ticker": "ACM", "exchange": "LSE", "currency": "GBP"}], "tax_classification": "foreign"}}, "instrument")
        self.instrument = state(self.user)["instruments"][0]["id"]

    def _commit(self, command, key):
        current = state(self.user)
        return commit(self.user, command, key=key, expected_revision=current["revision"])

    def _event(self, kind, quantity, price="100", account=None, event_id=None, sequence=1, **extra):
        data = {"kind": kind, "account_id": account or self.account_a, "instrument_id": self.instrument,
                "trade_date": "2025-01-01", "sequence": sequence, "quantity": str(quantity),
                "price": str(price), "currency": "USD", "fees": [], **extra}
        return {"action": "event", "data": data, **({"event_id": event_id} if event_id else {})}

    def test_A03_fractional_many_partial_sales_conserve_db_state(self):
        self._commit(self._event("buy", "0.300000000001", price="100", sequence=0), "buy")
        for n in range(3):
            command = self._event("sell", "0.100000000000", price="110", sequence=n + 1)
            self._commit(command, f"sell-{n}")
        current = state(self.user)
        self.assertEqual(Decimal(str(current["positions"][0]["quantity"])), Decimal("0.000000000001"))
        self.assertEqual(sum(Decimal(str(e.payload.get("quantity", 0))) for e in InvestmentEvent.objects.all() if e.kind in {"buy", "sell"}), Decimal("0.600000000001"))

    def test_A04_oversell_rolls_back_event_and_related_receipt(self):
        self._commit(self._event("buy", "1"), "buy")
        before = state(self.user)
        event_count, receipt_count = InvestmentEvent.objects.count(), IdempotencyReceipt.objects.count()
        with self.assertRaises(DomainError) as caught:
            self._commit(self._event("sell", "2", sequence=2), "oversell")
        self.assertEqual(caught.exception.code, "oversell")
        self.assertEqual(InvestmentEvent.objects.count(), event_count)
        self.assertEqual(IdempotencyReceipt.objects.count(), receipt_count)
        self.assertEqual(state(self.user), before)

    def test_A05_edit_rejected_when_it_would_invalidate_later_history_and_old_rows_unchanged(self):
        self._commit(self._event("buy", "2"), "buy")
        sale = self._commit(self._event("sell", "1", sequence=2), "sale")
        sale_id = sale["events"][-1]["id"]
        before = list(InvestmentEvent.objects.values_list("id", "revision", "payload"))
        changed = self._event("buy", "0.5", event_id=str(InvestmentEvent.objects.filter(kind="buy").get().id))
        changed["expected_event_revision"] = 1
        current = state(self.user)
        with self.assertRaises(DomainError):
            commit(self.user, changed, key="bad-edit", expected_revision=current["revision"])
        self.assertEqual(list(InvestmentEvent.objects.values_list("id", "revision", "payload")), before)
        self.assertEqual(state(self.user)["events"][-1]["id"], sale_id)

    def test_A10_A11_policy_year_and_snapshot_version_are_persisted_not_rewritten(self):
        self._commit({"action": "profile", "data": {"tax_year": 2025, "residency": "UA", "fullness": "confirmed", "fields": {"policy_id": "ua-2025-v1"}}}, "profile")
        before = state(self.user)["profiles"][0]
        self._commit({"action": "profile", "data": {"tax_year": 2026, "residency": "UA", "fullness": "draft", "fields": {"policy_id": "ua-2026-v1"}}}, "profile-2026")
        profiles = state(self.user)["profiles"]
        self.assertEqual(profiles[0]["tax_year"], 2026)
        self.assertEqual(profiles[0]["fields"]["policy_id"], "ua-2026-v1")
        self.assertNotEqual(profiles[0], before)

    def test_A12_transfer_preserves_origin_and_listing_tax_scope_in_db(self):
        self._commit(self._event("buy", "2", price="50"), "buy")
        self._commit(self._event("position_transfer", "1", account=self.account_a, destination_account_id=self.account_b, sequence=2), "move")
        current = state(self.user)
        self.assertEqual(sum(Decimal(str(p["quantity"])) for p in current["positions"]), Decimal("2"))
        moved = [p for p in current["positions"] if str(p["account_id"]) == str(self.account_b)][0]
        self.assertEqual(Decimal(str(moved["cost_currency"])), Decimal("50"))
        self.assertEqual(current["instruments"][0]["tax_classification"], "foreign")

    def test_A13_split_roundtrip_preserves_cost_and_creates_no_income(self):
        self._commit(self._event("buy", "2", price="50"), "buy")
        self._commit(self._event("split", "1", sequence=2, ratio="4"), "split")
        current = state(self.user)
        self.assertEqual(Decimal(str(current["positions"][0]["quantity"])), Decimal("8"))
        self.assertEqual(Decimal(str(current["positions"][0]["cost_currency"])), Decimal("100"))
        self.assertEqual([e["kind"] for e in current["events"]], ["buy", "split"])

    def test_A16_repeated_commit_is_idempotent_and_has_one_db_posting(self):
        command = self._event("buy", "1")
        first = self._commit(command, "repeat")
        second = commit(self.user, command, key="repeat", expected_revision=0)
        self.assertEqual(first, second)
        self.assertEqual(InvestmentEvent.objects.filter(kind="buy").count(), 1)
        self.assertEqual(IdempotencyReceipt.objects.filter(key="repeat").count(), 1)

    def test_A18_R29_canonical_import_preview_roundtrip_and_empty_scope(self):
        self._commit(self._event("buy", "1"), "buy")
        before = state(self.user)
        package = {"scope": "personal", "events": before["events"], "rates": [], "prices": []}
        draft = prepare(self.user, {"action": "import", "data": {"package": package}})
        self.assertEqual(draft["preview"]["proposed_events"], [])
        self._commit({"action": "import", "data": {"package": package}}, "roundtrip")
        self.assertEqual(state(self.user)["events"], before["events"])
        self.assertEqual(ImportBatch.objects.count(), 1)

    def test_A19_other_user_cannot_read_or_mutate_guessed_event_id(self):
        self._commit(self._event("buy", "1"), "private-buy")
        event = InvestmentEvent.objects.get(kind="buy")
        self.assertEqual(state(self.user + 1)["events"], [])
        with self.assertRaises(DomainError) as caught:
            commit(self.user + 1, {"action": "event", "data": {"kind": "sell", "account_id": self.account_a, "instrument_id": self.instrument, "trade_date": "2025-01-02", "sequence": 1, "quantity": "1", "price": "100", "currency": "USD", "fees": []}, "event_id": str(event.id)}, key="guess", expected_revision=0)
        self.assertEqual(caught.exception.code, "forbidden")
        with connection.cursor() as cursor:
            cursor.execute("SELECT COUNT(*) FROM investments_investmentevent WHERE id=%s", [event.id])
            self.assertEqual(cursor.fetchone()[0], 1)

    def test_A23_missing_rate_stays_explicit_in_db_payload_and_not_zero(self):
        event = self._event("buy", "1", price="100")
        event["data"]["rate_snapshots"] = []
        self._commit(event, "missing-rate")
        current = state(self.user)
        self.assertTrue(current["warnings"] or current["replay"].get("warnings"))
        self.assertNotEqual(current["replay"]["cash"][self.account_a]["USD"], "0")
