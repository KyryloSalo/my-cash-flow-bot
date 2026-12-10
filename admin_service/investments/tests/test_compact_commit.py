"""Bounded HTTP write receipts must not weaken atomic financial replay."""
import json
from unittest.mock import patch

from django.test import TestCase

from investments import services
from investments.models import IdempotencyReceipt, Instrument, InvestmentAccount, InvestmentEvent, InvestmentScope
from investments.money import DomainError


class CompactCommitTests(TestCase):
    user = 91401

    def setUp(self):
        self.scope = InvestmentScope.objects.create(owner_user_id=self.user)
        self.account = InvestmentAccount.objects.create(
            scope=self.scope, owner_user_id=self.user, name="Synthetic broker", cash_mode="complete",
            opening_cash=[{"currency": "UAH", "amount": "1000", "date": "2024-01-01"}],
        )
        self.instrument = Instrument.objects.create(
            scope=self.scope, owner_user_id=self.user, name="Synthetic security", asset_type="stock",
        )

    def command(self, kind="buy", quantity="1", sequence=1):
        return {"action": "event", "data": {
            "kind": kind, "account_id": str(self.account.pk), "instrument_id": str(self.instrument.pk),
            "quantity": quantity, "price": "10", "currency": "UAH", "trade_date": "2025-01-01",
            "sequence": sequence,
        }}

    def test_compact_commit_validates_once_and_persists_only_bounded_receipt(self):
        with patch.object(services, "_replay", wraps=services._replay) as replay, \
             patch.object(services, "state", wraps=services.state) as state:
            result = services.commit(self.user, self.command(), key="bounded", expected_revision=0, compact=True)
        self.assertEqual(result, {"confirmed": True, "revision": 1, "scope_id": str(self.scope.pk)})
        replay.assert_called_once()
        self.assertIs(replay.call_args.kwargs["include_audit"], False)
        state.assert_not_called()
        receipt = IdempotencyReceipt.objects.get(scope=self.scope, key="bounded")
        self.assertEqual(receipt.result, result)
        self.assertLess(len(json.dumps(receipt.result)), 1000)
        self.assertEqual(InvestmentEvent.objects.filter(scope=self.scope).count(), 1)
        current = services.state(self.user)
        self.assertEqual(current["cash"][str(self.account.pk)]["UAH"], "990")
        self.assertEqual(current["positions"][0]["quantity"], "1")

    def test_compact_retry_returns_original_receipt_without_replay_or_second_write(self):
        first = services.commit(self.user, self.command(), key="retry", expected_revision=0, compact=True)
        with patch.object(services, "_replay", wraps=services._replay) as replay:
            retried = services.commit(self.user, self.command(), key="retry", expected_revision=0, compact=True)
        self.assertEqual(retried, first)
        replay.assert_not_called()
        self.assertEqual(InvestmentEvent.objects.filter(scope=self.scope).count(), 1)
        self.assertEqual(IdempotencyReceipt.objects.filter(scope=self.scope).count(), 1)

    def test_compact_validation_still_rolls_back_oversell_and_receipt(self):
        before = services.state(self.user)
        with self.assertRaises(DomainError) as caught:
            services.commit(self.user, self.command("sell"), key="oversell", expected_revision=0, compact=True)
        self.assertEqual(caught.exception.code, "oversell")
        self.assertEqual(services.state(self.user), before)
        self.assertFalse(InvestmentEvent.objects.filter(scope=self.scope).exists())
        self.assertFalse(IdempotencyReceipt.objects.filter(scope=self.scope).exists())

    def test_default_service_shape_keeps_full_audit(self):
        result = services.commit(self.user, self.command(), key="legacy", expected_revision=0)
        self.assertIn("events", result)
        self.assertIn("replay", result)
        self.assertIn("lots", result["replay"])
        self.assertEqual(result, IdempotencyReceipt.objects.get(scope=self.scope, key="legacy").result)

    def test_http_prepare_has_one_replay_and_only_the_proposed_event_audit(self):
        from types import SimpleNamespace
        from django.test import RequestFactory
        from django.utils import timezone
        from investments import views

        InvestmentEvent.objects.bulk_create([
            InvestmentEvent(scope=self.scope, account=self.account, owner_user_id=self.user,
                kind="buy", trade_date="2025-01-01", sequence=index,
                payload={"instrument_id": str(self.instrument.pk), "quantity": "1",
                         "price": "1", "currency": "UAH"})
            for index in range(100)
        ])
        request = RequestFactory().post("/app/api/investments/prepare/",
            json.dumps(self.command(sequence=101)), content_type="application/json")
        with patch.object(views, "_access", return_value=SimpleNamespace(pk=self.user, created_at=timezone.now())), \
             patch.object(views, "_family_scope", return_value=None), \
             patch.object(services, "_replay", wraps=services._replay) as replay:
            response = views.prepare(request)

        self.assertEqual(response.status_code, 200)
        self.assertLess(len(response.content), 20000)
        self.assertEqual(replay.call_count, 1)
        draft = json.loads(response.content)["draft"]
        self.assertEqual(draft["revision"], 0)
        self.assertEqual(set(draft["preview"]["replay"]["events"]), {"preview"})
        self.assertEqual(draft["preview"]["replay"]["events"]["preview"]["gross"], "10")
        self.assertEqual(draft["preview"]["cash"][str(self.account.pk)]["UAH"], "890")
        self.assertEqual(InvestmentEvent.objects.filter(scope=self.scope).count(), 100)
        self.assertFalse(IdempotencyReceipt.objects.filter(scope=self.scope).exists())
