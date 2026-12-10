"""Committed-import undo: real PG, soft audit, immutable snapshots and fail-closed dependencies."""
from copy import deepcopy
from datetime import timedelta
import uuid

from django.test import TestCase
from django.utils import timezone

from investments import models as m
from investments.money import DomainError
from investments.services import commit, prepare, state, tax_state


class ImportUndoTests(TestCase):
    @classmethod
    def setUpClass(cls):
        from investments.tests.finance_fixtures import ensure_finance_schema
        ensure_finance_schema()
        super().setUpClass()

    def setUp(self):
        from users.models import TelegramUser
        self.user, self.other = 947001, 947002
        for user in (self.user, self.other):
            TelegramUser.objects.create(tg_user_id=user, first_name="Synthetic import undo")
            state(user)
        self.scope = m.InvestmentScope.objects.get(owner_user_id=self.user)
        self.a, self.b, self.i = [str(uuid.uuid4()) for _ in range(3)]
        self.package = {"accounts": [
            {"id": self.a, "name": "Imported A", "cash_mode": "complete", "opening_cash": [
                {"date": "2024-12-31", "currency": "UAH", "amount": "200"}]},
            {"id": self.b, "name": "Imported B", "cash_mode": "complete"}],
            "instruments": [{"id": self.i, "name": "Synthetic ETF", "asset_type": "etf"}],
            "events": [
                {"id": "undo-buy", "kind": "buy", "account_id": self.a, "instrument_id": self.i,
                 "trade_date": "2025-01-01", "currency": "UAH", "quantity": "1.5", "price": "50",
                 "fees": [{"amount": "0.1", "currency": "UAH"}]},
                {"id": "undo-transfer", "kind": "cash_transfer", "account_id": self.a,
                 "destination_account_id": self.b, "trade_date": "2025-01-02", "currency": "UAH", "amount": "10"},
                {"id": "undo-dividend", "kind": "dividend", "account_id": self.b, "instrument_id": self.i,
                 "trade_date": "2025-01-03", "currency": "UAH", "gross": "2", "withheld": "0.2", "fees": []}],
            "prices": [{"instrument_id": self.i, "currency": "UAH", "date": "2025-01-04", "price": "60"}]}
        self.confirm({"action": "import", "data": {"package": deepcopy(self.package)}}, "original")
        self.batch = self.scope.import_batches.get()

    def confirm(self, command, key):
        draft = prepare(self.user, command)
        return commit(self.user, draft, key=key)

    def snapshot(self):
        from accounts.models import Account
        from transactions.models import Transaction
        models = (m.InvestmentScope, m.InvestmentAccount, m.Instrument, m.InvestmentEvent,
                  m.PriceSnapshot, m.ImportBatch, m.IdempotencyReceipt, m.InvestmentArtifact, Account)
        values = {model.__name__: list(model.objects.order_by("pk").values()) for model in models}
        values["Transaction"] = list(Transaction.all_objects.order_by("pk").values())
        return values

    def command(self):
        return {"action": "import_undo", "data": {"batch_id": str(self.batch.pk)}}

    def assert_blocked_unchanged(self, code="import_undo_dependency"):
        before = self.snapshot()
        for operation in (lambda: prepare(self.user, self.command()),
                          lambda: commit(self.user, self.command(), key="blocked", expected_revision=state(self.user)["revision"])):
            with self.assertRaises(DomainError) as caught:
                operation()
            self.assertEqual(caught.exception.code, code)
            self.assertEqual(self.snapshot(), before)

    def test_batch_records_complete_explicit_effects(self):
        self.assertEqual(self.batch.effects["version"], 2)
        self.assertEqual(set(self.batch.effects["created_accounts"]), {self.a, self.b})
        self.assertEqual(set(self.batch.effects["created_instruments"]), {self.i})
        self.assertEqual(len(self.batch.effects["created_prices"]), 1)
        self.assertEqual(set(self.batch.effects["events"]), set(self.batch.row_ids))
        self.assertTrue(self.batch.effects["ledger"])

    def test_preview_no_write_confirm_reverse_ledger_soft_audit_and_retry(self):
        from transactions.models import Transaction
        from investments.capital import _project
        artifact = m.InvestmentArtifact.objects.create(owner_tg_user_id=self.user, portfolio=self.scope,
            filename="synthetic-immutable-report.json", content_type="application/json",
            content=b'{"synthetic":true}', expires_at=timezone.now() + timedelta(days=1),
            snapshot={"revision": state(self.user)["revision"], "ids": self.batch.row_ids}, policy_version="synthetic-only")
        before = self.snapshot()
        original_batch_payload = deepcopy(self.batch.raw_source)
        draft = prepare(self.user, self.command())
        self.assertEqual(self.snapshot(), before)
        self.assertEqual(draft["preview"]["cash"], {})
        self.assertIn(str(artifact.pk), draft["preview"]["import_undo"]["preserved_artifact_ids"])
        result = commit(self.user, draft, key="undo")
        self.assertEqual(result["revision"], draft["revision"] + 1)
        after = self.snapshot()
        self.assertEqual(commit(self.user, draft, key="undo"), result)
        self.assertEqual(self.snapshot(), after)
        current = state(self.user)
        for field in ("events", "positions", "accounts", "instruments", "prices"):
            self.assertEqual(current[field], [], field)
        self.assertEqual(current["cash"], {})
        self.assertEqual(tax_state(self.user)["events"], [])
        self.assertEqual(_project([self.scope], as_of=timezone.localdate())["status"], "empty")
        self.assertEqual(m.InvestmentEvent.objects.filter(scope=self.scope).count(), 3)
        self.assertEqual(m.InvestmentAccount.objects.filter(scope=self.scope).count(), 2)
        self.assertTrue(all(e.deleted_at for e in self.scope.events.all()))
        self.assertFalse(Transaction.all_objects.filter(tg_user_id=self.user, is_deleted=False).exists())
        artifact.refresh_from_db()
        self.assertEqual(bytes(artifact.content), b'{"synthetic":true}')
        self.assertEqual(artifact.snapshot, {"revision": draft["revision"], "ids": self.batch.row_ids})
        self.batch.refresh_from_db()
        self.assertEqual(self.batch.status, "undone")
        self.assertEqual(self.batch.undo["actor_user_id"], self.user)
        self.assertEqual(self.batch.raw_source, original_batch_payload)

    def test_later_sale_blocks_even_when_replay_might_still_be_possible(self):
        self.confirm({"action": "event", "data": {"kind": "sell", "account_id": self.a, "instrument_id": self.i,
            "trade_date": "2025-01-05", "currency": "UAH", "quantity": "0.1", "price": "70", "fees": []}}, "later-sale")
        self.assert_blocked_unchanged()

    def test_later_price_is_dependency(self):
        self.confirm({"action": "price", "data": {"instrument_id": self.i, "date": "2025-01-05", "currency": "UAH", "price": "61"}}, "later-price")
        self.assert_blocked_unchanged()

    def test_duplicate_only_batch_tracks_reuse_and_blocks_first_undo(self):
        self.confirm({"action": "import", "data": {"package": deepcopy(self.package)}}, "duplicate")
        self.assertEqual(self.scope.import_batches.count(), 2)
        self.assert_blocked_unchanged()

    def test_modified_imported_event_is_dependency(self):
        event = self.scope.events.get(kind="buy")
        row = deepcopy(event.payload)
        row["quantity"] = "1.4"
        self.confirm({"action": "event", "event_id": str(event.pk), "expected_event_revision": event.revision, "data": row}, "edit")
        self.assert_blocked_unchanged()

    def test_modified_resource_or_posting_is_not_silently_discarded(self):
        m.InvestmentAccount.objects.filter(pk=self.a).update(name="A later rename")
        self.assert_blocked_unchanged()

    def funded_batch(self):
        from accounts.models import Account
        from investments.services import state
        self.cash_before_funding = deepcopy(state(self.user)["cash"])
        primary = Account.objects.create(tg_user_id=self.user, label="Synthetic source", currency="UAH", balance="500")
        account_id = str(uuid.uuid4())
        package = {"accounts": [{"id": account_id, "name": "Funded target", "cash_mode": "complete"}],
                   "events": [{"id": "funded-import", "kind": "deposit", "account_id": account_id,
                               "source_account_id": primary.pk, "currency": "UAH", "amount": "100", "trade_date": "2025-02-01"}]}
        self.confirm({"action": "import", "data": {"package": package}}, "funded")
        self.batch = self.scope.import_batches.order_by("-created_at", "-pk").first()
        primary.refresh_from_db()
        self.assertEqual(str(primary.balance), "400.00")
        return primary

    def test_funding_undo_restores_primary_cash_exactly(self):
        from investments.services import commit, prepare
        primary = self.funded_batch()
        result = commit(self.user, prepare(self.user, self.command()), key="undo-funding")
        primary.refresh_from_db()
        self.assertEqual(str(primary.balance), "500.00")
        self.assertEqual(result["cash"], self.cash_before_funding)

    def test_changed_primary_owner_blocks_before_any_reversal(self):
        from accounts.models import Account
        primary = self.funded_batch()
        Account.objects.filter(pk=primary.pk).update(tg_user_id=self.other)
        self.assert_blocked_unchanged()

    def test_rate_only_batch_cannot_ignore_a_later_operation(self):
        snapshot = {"requested_date": "2025-01-01", "effective_date": "2025-01-01", "currency": "USD", "value": "40", "source": "synthetic-undo-only"}
        self.confirm({"action": "import", "data": {"package": {"events": [], "rates": [snapshot]}}}, "rates-only")
        self.batch = self.scope.import_batches.order_by("-created_at", "-pk").first()
        self.confirm({"action": "event", "data": {"kind": "fee", "account_id": self.a, "currency": "UAH", "amount": "1", "trade_date": "2025-02-02"}}, "later-fee")
        self.assert_blocked_unchanged()

    def test_legacy_batch_without_effect_index_fails_closed(self):
        m.ImportBatch.objects.filter(pk=self.batch.pk).update(effects={})
        self.assert_blocked_unchanged("import_undo_unavailable")

    def test_scope_acl_and_stale_confirmation_leave_every_related_row_unchanged(self):
        before = self.snapshot()
        with self.assertRaises(DomainError) as caught:
            prepare(self.other, self.command())
        self.assertIn(caught.exception.code, {"not_found", "forbidden"})
        self.assertEqual(self.snapshot(), before)
        draft = prepare(self.user, self.command())
        self.confirm({"action": "instrument", "data": {"name": "Unrelated new asset", "asset_type": "stock"}}, "change")
        before = self.snapshot()
        with self.assertRaises(DomainError) as caught:
            commit(self.user, draft, key="stale-undo")
        self.assertEqual(caught.exception.code, "revision_conflict")
        self.assertEqual(self.snapshot(), before)

    def ledger_pair(self, primary, *, at, owner=None, deleted_at=None):
        """Valid zero-net ledger pair: balance equality alone cannot prove no dependency."""
        from transactions.models import Transaction
        for kind in ("income", "expense"):
            Transaction.all_objects.create(tg_user_id=owner or self.user, family_id=None,
                account_id=primary.pk, date=timezone.localdate(), type=kind, amount="1",
                currency="UAH", source="synthetic-review-regression", created_at=at,
                is_deleted=False, deleted_at=deleted_at, metadata={})

    def test_same_timestamp_ledger_activity_is_not_before_import(self):
        primary = self.funded_batch()
        self.ledger_pair(primary, at=self.batch.created_at)
        self.assert_blocked_unchanged()

    def test_backdated_new_ledger_rows_are_still_dependencies(self):
        primary = self.funded_batch()
        self.ledger_pair(primary, at=self.batch.created_at - timedelta(days=1))
        self.assert_blocked_unchanged()

    def test_database_assigned_ledger_timestamps_remain_dependencies(self):
        from transactions.models import Transaction
        primary = self.funded_batch()
        self.ledger_pair(primary, at=None)
        dates = list(Transaction.all_objects.filter(account_id=primary.pk,
            source="synthetic-review-regression").values_list("created_at", flat=True))
        self.assertTrue(dates and all(value is not None for value in dates), dates)
        self.assert_blocked_unchanged()

    def test_deleted_at_tombstones_are_not_live_ledger_dependencies(self):
        from transactions.models import Transaction
        primary = self.funded_batch()
        self.ledger_pair(primary, at=self.batch.created_at + timedelta(seconds=1), deleted_at=timezone.now())
        before = list(Transaction.all_objects.filter(source="synthetic-review-regression").order_by("pk").values())
        self.confirm(self.command(), "undo-with-tombstones")
        primary.refresh_from_db()
        self.assertEqual(str(primary.balance), "500.00")
        self.assertEqual(list(Transaction.all_objects.filter(source="synthetic-review-regression").order_by("pk").values()), before)

    def test_foreign_owner_on_primary_cash_is_a_fail_closed_anomaly(self):
        primary = self.funded_batch()
        self.ledger_pair(primary, at=self.batch.created_at - timedelta(days=1), owner=self.other)
        self.assert_blocked_unchanged()

    def test_historical_event_edit_after_rate_import_is_a_dependency(self):
        self.confirm({"action": "event", "data": {"kind": "dividend", "account_id": self.a,
            "instrument_id": self.i, "trade_date": "2025-03-01", "currency": "USD",
            "gross": "2", "withheld": "0", "fees": []}}, "older-dividend")
        event = self.scope.events.filter(kind="dividend", trade_date="2025-03-01").get()
        snapshot = {"requested_date": "2025-03-01", "effective_date": "2025-03-01",
                    "currency": "USD", "value": "40", "source": "synthetic-review-only"}
        self.confirm({"action": "import", "data": {"package": {"events": [], "rates": [snapshot]}}}, "fx-before-edit")
        self.batch = self.scope.import_batches.order_by("-created_at", "-pk").first()
        row = deepcopy(event.payload)
        row["gross"] = "3"
        self.confirm({"action": "event", "event_id": str(event.pk),
                      "expected_event_revision": event.revision, "data": row}, "older-row-new-revision")
        self.assert_blocked_unchanged()

    def assert_rate_slot_overlap_blocks(self, changes):
        snapshot = {"requested_date": "2025-04-01", "effective_date": "2025-04-01",
                    "currency": "USD", "value": "40", "source": "synthetic-review-only", "id": "first-fx"}
        self.confirm({"action": "import", "data": {"package": {"events": [], "rates": [snapshot]}}}, "first-fx-slot")
        self.batch = self.scope.import_batches.order_by("-created_at", "-pk").first()
        later = dict(snapshot, **changes)
        self.confirm({"action": "import", "data": {"package": {"events": [], "rates": [later]}}}, "second-fx-slot")
        self.assert_blocked_unchanged()

    def test_fx_value_format_does_not_evade_slot_dependency(self):
        self.assert_rate_slot_overlap_blocks({"value": "40.0000"})

    def test_fx_id_and_source_do_not_evade_slot_dependency(self):
        self.assert_rate_slot_overlap_blocks({"id": "other-fx", "source": "other-synthetic-source"})

    def test_fx_override_metadata_does_not_evade_slot_dependency(self):
        self.assert_rate_slot_overlap_blocks({"effective_date": "2025-03-31", "override": True, "confirmed": True})

    def test_backdated_later_import_cannot_hide_a_dependency(self):
        from investments.models import ImportBatch
        self.confirm({"action": "import", "data": {"package": deepcopy(self.package)}}, "later-import-with-earlier-clock")
        later = self.scope.import_batches.exclude(pk=self.batch.pk).get()
        ImportBatch.objects.filter(pk=later.pk).update(created_at=self.batch.created_at - timedelta(days=1))
        self.assert_blocked_unchanged()

    def test_backdated_later_price_cannot_hide_a_dependency(self):
        self.confirm({"action": "price", "data": {"instrument_id": self.i, "currency": "UAH",
            "price": "62", "date": "2025-03-02", "source": "synthetic-clock-regression"}}, "later-quote-old-clock")
        quote = self.scope.prices.get(price_date="2025-03-02")
        self.scope.prices.filter(pk=quote.pk).update(created_at=self.batch.created_at - timedelta(days=1))
        self.assert_blocked_unchanged()

    def test_v1_effect_index_without_causal_baseline_is_not_guessed(self):
        legacy = deepcopy(self.batch.effects)
        legacy["version"] = 1
        legacy.pop("causal_baseline")
        self.scope.import_batches.filter(pk=self.batch.pk).update(effects=legacy)
        self.assert_blocked_unchanged("import_undo_unavailable")

    def test_rate_only_undo_preview_matches_the_post_commit_financial_projection(self):
        self.confirm({"action": "event", "data": {"kind": "dividend", "account_id": self.a,
            "instrument_id": self.i, "trade_date": "2025-03-01", "currency": "USD",
            "gross": "2", "withheld": "0", "fees": []}}, "dividend-before-fx-preview")
        snapshot = {"requested_date": "2025-03-01", "effective_date": "2025-03-01",
                    "currency": "USD", "value": "40", "source": "synthetic-review-only"}
        self.confirm({"action": "import", "data": {"package": {"events": [], "rates": [snapshot]}}}, "fx-preview-source")
        self.batch = self.scope.import_batches.order_by("-created_at", "-pk").first()
        before = self.snapshot()
        draft = prepare(self.user, self.command())
        self.assertEqual(self.snapshot(), before)
        self.assertTrue(any(row["code"]=="missing_rate" for row in draft["preview"]["replay"]["warnings"]))
        result = commit(self.user, draft, key="undo-rate-only-preview")
        self.assertEqual(result["replay"], draft["preview"]["replay"])
        self.assertEqual(state(self.user)["replay"], draft["preview"]["replay"])

    def test_malformed_v2_index_is_structured_refusal_without_any_write(self):
        original = deepcopy(self.batch.effects)
        variants = {}
        for key in ("used_event_ids", "used_price_ids", "touched_account_ids", "touched_instrument_ids"):
            value = deepcopy(original); value.pop(key); variants["missing_" + key] = value
        value = deepcopy(original); value["used_event_ids"] = None; variants["null_used_events"] = value
        value = deepcopy(original); value["touched_account_ids"] = [{}]; variants["unhashable_touched_id"] = value
        value = deepcopy(original); value["causal_baseline"]["batch_ids"] = "not-a-list"; variants["batch_ids_string"] = value
        value = deepcopy(original); value["causal_baseline"]["ledger"] = {"+1": "0" * 64}; variants["noncanonical_ledger_id"] = value
        value = deepcopy(original); value["events"][next(iter(value["events"]))] = "invalid"; variants["invalid_sha256"] = value
        value = deepcopy(original); value["rate_snapshots"] = [{"slot": [None, {}], "sha256": "0" * 64}]; variants["invalid_rate_slot"] = value
        value = deepcopy(original); value["notes"] = "not part of the immutable index schema"; variants["unknown_member"] = value
        for label, effects in variants.items():
            with self.subTest(index=label):
                self.batch.effects = effects
                self.batch.save(update_fields=["effects"])
                self.assert_blocked_unchanged("import_undo_unavailable")

    def test_malformed_later_index_is_not_silently_ignored(self):
        self.confirm({"action": "import", "data": {"package": deepcopy(self.package)}}, "malformed-later")
        later = self.scope.import_batches.exclude(pk=self.batch.pk).get()
        later.effects["used_event_ids"] = None
        later.save(update_fields=["effects"])
        self.assert_blocked_unchanged("import_undo_unavailable")

    def assert_post_plan_instrument_drift_rolls_back(self, changes):
        # Fault injection tests write-side defense, not a claimed public ACL bypass.
        from unittest.mock import patch
        from investments import import_undo
        real_plan = import_undo.plan
        def plan_then_drift(*args, **kwargs):
            result = real_plan(*args, **kwargs)
            m.Instrument.objects.filter(scope=self.scope, pk=self.i).update(**changes)
            return result
        before = self.snapshot()
        revision = state(self.user)["revision"]
        with patch.object(import_undo, "plan", side_effect=plan_then_drift):
            with self.assertRaises(DomainError) as caught:
                commit(self.user, self.command(), key="write-side-drift", expected_revision=revision)
        self.assertEqual(caught.exception.code, "import_undo_dependency")
        self.assertEqual(self.snapshot(), before)

    def test_post_plan_created_instrument_owner_drift_rolls_back_all_writes(self):
        self.assert_post_plan_instrument_drift_rolls_back({"owner_user_id": self.other})

    def test_post_plan_created_instrument_scope_drift_rolls_back_all_writes(self):
        other_scope = m.InvestmentScope.objects.get(owner_user_id=self.other)
        self.assert_post_plan_instrument_drift_rolls_back({"scope_id": other_scope.pk})

    def test_family_owner_can_undo_member_created_resources(self):
        from django.db import connection
        from subscriptions.models import Subscription
        from users.models import TelegramUser
        from investments.exchange import map_package
        family_id = 991198
        owner = TelegramUser.objects.get(pk=self.other)
        Subscription.objects.create(user=owner, status="active", started_at=timezone.now(),
            expires_at=timezone.now() + timedelta(days=7), source="system")
        with connection.cursor() as cursor:
            cursor.execute("INSERT INTO families (id,name,owner_user_id,status,created_at,updated_at) VALUES (%s,%s,%s,'active',%s,%s)",
                [family_id, "Synthetic undo family", self.other, timezone.now(), timezone.now()])
            for actor, role in ((self.other, "owner"), (self.user, "member")):
                cursor.execute("INSERT INTO family_members (family_id,user_id,role,status,created_at,updated_at) VALUES (%s,%s,%s,'active',%s,%s)",
                    [family_id, actor, role, timezone.now(), timezone.now()])
        private_before = state(self.user)
        mapping = {section: {row["id"]: str(uuid.uuid4()) for row in self.package[section]}
                   for section in ("accounts", "instruments")}
        package = map_package(self.package, mapping["accounts"], mapping["instruments"])
        request = {"action": "import", "data": {"package": package}}
        draft = prepare(self.user, request, family_id=family_id)
        commit(self.user, draft, key="family-member-import", family_id=family_id)
        batch = m.ImportBatch.objects.get(scope__family_id=family_id)
        self.assertEqual(batch.actor_user_id, self.user)
        self.assertNotEqual(batch.actor_user_id, self.other)
        command = {"action": "import_undo", "data": {"batch_id": str(batch.pk)}}
        pending = prepare(self.other, command, family_id=family_id)
        commit(self.other, pending, key="family-owner-undo", family_id=family_id)
        restored = state(self.other, family_id=family_id)
        self.assertEqual(restored["accounts"], [])
        self.assertEqual(restored["instruments"], [])
        self.assertEqual(restored["cash"], {})
        batch.refresh_from_db()
        self.assertEqual(batch.status, "undone")
        self.assertEqual(batch.undo["actor_user_id"], self.other)
        self.assertEqual(state(self.user), private_before)
