"""Real PostgreSQL regression for the primary ledger/broker cash boundary."""
from copy import deepcopy
from decimal import Decimal

from django.db import connection
from django.test import TestCase
from django.utils import timezone

from accounts.models import Account
from common.test_helpers import ensure_runtime_finance_tables
from investments.engine import replay
from investments.ledger import sync_ledger_posting
from investments.models import InvestmentAccount, InvestmentEvent, InvestmentScope
from investments.services import commit, prepare, state
from investments.money import DomainError
from transactions.models import Transaction
from users.models import TelegramUser


class PrimaryLedgerCashTests(TestCase):
    @classmethod
    def setUpClass(cls):
        # Unmanaged runtime tables are deliberately real, isolated test tables.
        if connection.vendor != "postgresql":
            import unittest
            raise unittest.SkipTest("Real PostgreSQL acceptance is required")
        tables = set(connection.introspection.table_names())
        if "users" not in tables:
            with connection.schema_editor() as editor:
                editor.create_model(TelegramUser)
        ensure_runtime_finance_tables()
        for model in (Account, Transaction):
            with connection.cursor() as cursor:
                columns = {c.name for c in connection.introspection.get_table_description(cursor, model._meta.db_table)}
            with connection.schema_editor() as editor:
                for field in model._meta.local_fields:
                    if field.column not in columns:
                        editor.add_field(model, field)
        super().setUpClass()

    def setUp(self):
        self.user = TelegramUser.objects.create(tg_user_id=841001)
        self.source = Account.objects.create(tg_user=self.user, label="Synthetic EUR source", currency="EUR", balance="500")
        self.scope = InvestmentScope.objects.create(owner_user_id=self.user.pk)
        self.broker = InvestmentAccount.objects.create(scope=self.scope, owner_user_id=self.user.pk,
            name="Synthetic Broker", cash_mode="complete", linked_account_id=self.source.pk)

    def event(self, kind="deposit", **changes):
        payload = {"kind": kind, "account_id": str(self.broker.pk), "trade_date": "2025-01-01",
                   "sequence": 0, "amount": "100", "currency": "EUR", "source_currency": "EUR",
                   "source_amount": "105", "fees": [{"amount": "5", "currency": "EUR", "payer": "source", "paid_date": "2025-01-02"}], **changes}
        event = InvestmentEvent.objects.create(scope=self.scope, account=self.broker,
            owner_user_id=self.user.pk, kind=kind, trade_date=payload["trade_date"], payload=payload)
        return event

    def sync(self, event):
        return sync_ledger_posting(event=event, account=self.broker, actor_user_id=self.user.pk)

    def test_105_debit_100_credit_fee_is_one_real_capital_loss(self):
        event = self.event()
        self.sync(event)
        self.source.refresh_from_db()
        self.assertEqual(self.source.balance, Decimal("395"))
        broker = replay([{**event.payload, "id": str(event.pk)}], {}, cash_mode="complete")
        self.assertEqual(broker["cash"][str(self.broker.pk)]["EUR"], "100")
        posts = list(Transaction.objects.filter(metadata__investment_event_id=str(event.pk)).order_by("date"))
        self.assertEqual([(p.type, p.amount, p.flow_kind) for p in posts],
                         [("transfer", Decimal("100"), "transfer"), ("expense", Decimal("5"), "normal")])
        self.assertEqual(posts[1].date.isoformat(), "2025-01-02")

    def test_update_retry_delete_reverse_the_actual_persisted_cash_effect(self):
        event = self.event()
        self.sync(event)
        self.sync(event)
        self.source.refresh_from_db()
        self.assertEqual(self.source.balance, Decimal("395"))
        event.payload = {**event.payload, "amount": "200", "source_amount": "205"}
        event.save(update_fields=["payload"])
        self.sync(event)
        self.source.refresh_from_db()
        self.assertEqual(self.source.balance, Decimal("295"))
        event.deleted_at = timezone.now()
        event.save(update_fields=["deleted_at"])
        self.sync(event)
        self.source.refresh_from_db()
        self.assertEqual(self.source.balance, Decimal("500"))
        self.assertFalse(Transaction.objects.filter(metadata__investment_event_id=str(event.pk)).exists())

    def test_dividend_in_broker_never_credits_external_primary_source(self):
        event = self.event("dividend", gross="100", withheld="15", fees=[], source_country="US", instrument_id="stock")
        self.sync(event)
        self.source.refresh_from_db()
        self.assertEqual(self.source.balance, Decimal("500"))
        posts = Transaction.objects.filter(metadata__investment_event_id=str(event.pk))
        self.assertTrue(posts.filter(type="income", amount="100", currency="EUR", account_id__isnull=True).exists())
        self.assertTrue(posts.filter(type="expense", amount="15", currency="EUR", account_id__isnull=True).exists())

    def test_cross_currency_actual_legs_do_not_use_nbu_or_mix_units(self):
        event = self.event(amount="100", currency="USD", source_amount="85", fx_rate="0.8")
        self.sync(event)
        self.source.refresh_from_db()
        self.assertEqual(self.source.balance, Decimal("415"))
        transfer = Transaction.objects.get(metadata__investment_event_id=str(event.pk), type="transfer")
        self.assertEqual(transfer.fx_rate_text, "1 USD = 0.8 EUR")
        self.assertEqual((transfer.amount, transfer.currency, transfer.to_amount, transfer.to_currency),
                         (Decimal("80"), "EUR", Decimal("100"), "USD"))

    def test_selected_source_b_is_debited_instead_of_broker_default_a(self):
        source_b = Account.objects.create(tg_user=self.user, label="Source B", currency="EUR", balance="500")
        command = {"action": "event", "data": {"kind": "deposit", "account_id": str(self.broker.pk),
            "trade_date": "2025-01-01", "amount": "100", "currency": "EUR",
            "source_account_id": str(source_b.pk), "source_amount": "105",
            "fees": [{"amount": "5", "currency": "EUR", "payer": "source"}]}}
        original = deepcopy(command)
        draft = prepare(self.user.pk, command)
        self.source.refresh_from_db(); source_b.refresh_from_db()
        self.assertEqual((self.source.balance, source_b.balance), (Decimal("500"), Decimal("500")))
        self.assertEqual(command, original)
        self.assertFalse(InvestmentEvent.objects.filter(scope=self.scope).exists())
        commit(self.user.pk, draft, idempotency_key="source-b-confirmed")
        self.source.refresh_from_db(); source_b.refresh_from_db()
        self.assertEqual((self.source.balance, source_b.balance), (Decimal("500"), Decimal("395")))
        self.assertEqual(Decimal(state(self.user.pk)["cash"][str(self.broker.pk)]["EUR"]), Decimal("100"))
        posts = Transaction.objects.filter(source="investments")
        self.assertEqual(set(posts.values_list("account_id", flat=True)), {source_b.pk})

    def funding_command(self, source_id):
        return {"action": "event", "data": {"kind": "deposit", "account_id": str(self.broker.pk),
            "trade_date": "2025-01-01", "amount": "100", "currency": "EUR",
            "source_account_id": source_id, "source_amount": "105",
            "fees": [{"amount": "5", "currency": "EUR", "payer": "source"}]}}

    def test_explicit_external_source_never_falls_back_to_linked_account(self):
        command = self.funding_command(None)
        commit(self.user.pk, prepare(self.user.pk, command), idempotency_key="external-source")
        self.source.refresh_from_db()
        self.assertEqual(self.source.balance, Decimal("500"))
        self.assertIsNone(self.scope.events.get().payload["source_account_id"])
        self.assertFalse(Transaction.objects.filter(source="investments").exists())
        self.assertEqual(Decimal(state(self.user.pk)["cash"][str(self.broker.pk)]["EUR"]), Decimal("100"))

    def test_foreign_private_source_is_denied_before_preview_or_write(self):
        foreign_user = TelegramUser.objects.create(tg_user_id=9917731)
        foreign = Account.objects.create(tg_user=foreign_user, label="Other actor", currency="EUR", balance="500")
        with self.assertRaises(DomainError) as error:
            prepare(self.user.pk, self.funding_command(str(foreign.pk)))
        self.assertEqual(error.exception.code, "forbidden")
        self.assertFalse(self.scope.events.exists())
        self.assertFalse(Transaction.objects.filter(source="investments").exists())
        foreign.refresh_from_db(); self.source.refresh_from_db()
        self.assertEqual((foreign.balance, self.source.balance), (Decimal("500"), Decimal("500")))

    def test_selected_source_works_without_a_broker_default_link(self):
        self.broker.linked_account_id = None
        self.broker.save(update_fields=["linked_account_id"])
        command = self.funding_command(str(self.source.pk))
        commit(self.user.pk, prepare(self.user.pk, command), idempotency_key="source-without-default")
        self.source.refresh_from_db()
        self.assertEqual(self.source.balance, Decimal("395"))
        self.assertEqual(Decimal(state(self.user.pk)["cash"][str(self.broker.pk)]["EUR"]), Decimal("100"))

    def test_actual_fx_uses_selected_source_currency_not_default_link_currency(self):
        source_b = Account.objects.create(tg_user=self.user, label="Source PLN", currency="PLN", balance="500")
        command = self.funding_command(str(source_b.pk))
        amount = Decimal("100") * Decimal("0.8") + Decimal("5")
        command["data"].update(currency="USD", source_amount=str(amount), fx_rate="0.8",
                                fees=[{"amount": "5", "currency": "PLN", "payer": "source"}])
        draft = prepare(self.user.pk, command)
        self.assertEqual(draft["command"]["data"]["source_currency"], "PLN")
        commit(self.user.pk, draft, idempotency_key="selected-source-fx")
        self.source.refresh_from_db(); source_b.refresh_from_db()
        self.assertEqual((self.source.balance, source_b.balance), (Decimal("500"), Decimal("500") - amount))
        self.assertEqual(Decimal(state(self.user.pk)["cash"][str(self.broker.pk)]["USD"]), Decimal("100"))
        transfer = Transaction.objects.get(type="transfer")
        self.assertEqual((transfer.account_id, transfer.currency, transfer.to_currency), (source_b.pk, "PLN", "USD"))

    def test_source_edit_and_delete_reverse_the_persisted_source_not_the_default(self):
        source_b = Account.objects.create(tg_user=self.user, label="Source B", currency="EUR", balance="500")
        command = self.funding_command(str(source_b.pk))
        first = commit(self.user.pk, prepare(self.user.pk, command), idempotency_key="edit-source-b")
        event = self.scope.events.get()
        self.assertEqual(commit(self.user.pk, prepare(self.user.pk, command), idempotency_key="edit-source-b"), first)
        update = self.funding_command(str(self.source.pk))
        update.update(event_id=str(event.pk), expected_event_revision=event.revision)
        commit(self.user.pk, prepare(self.user.pk, update), idempotency_key="edit-source-a")
        self.source.refresh_from_db(); source_b.refresh_from_db()
        self.assertEqual((self.source.balance, source_b.balance), (Decimal("395"), Decimal("500")))
        event.refresh_from_db()
        deletion = {"action": "event_delete", "event_id": str(event.pk),
                    "expected_event_revision": event.revision, "data": deepcopy(event.payload)}
        commit(self.user.pk, prepare(self.user.pk, deletion), idempotency_key="delete-source-event")
        self.source.refresh_from_db(); source_b.refresh_from_db()
        self.assertEqual((self.source.balance, source_b.balance), (Decimal("500"), Decimal("500")))
        self.assertFalse(Transaction.objects.filter(source="investments").exists())

    def test_identical_reimport_of_selected_source_funding_is_cash_neutral(self):
        source_b = Account.objects.create(tg_user=self.user, label="Source B", currency="EUR", balance="500")
        command = self.funding_command(str(source_b.pk))
        commit(self.user.pk, prepare(self.user.pk, command), idempotency_key="fund-before-import")
        before = state(self.user.pk)
        posts = list(Transaction.objects.filter(source="investments").values_list("pk", flat=True))
        package = {key: deepcopy(before[key]) for key in ("accounts", "instruments", "events")}
        imported = prepare(self.user.pk, {"action": "import", "data": {"package": package}})
        commit(self.user.pk, imported, idempotency_key="same-source-import")
        self.source.refresh_from_db(); source_b.refresh_from_db()
        self.assertEqual((self.source.balance, source_b.balance), (Decimal("500"), Decimal("395")))
        self.assertEqual(state(self.user.pk)["events"], before["events"])
        self.assertEqual(list(Transaction.objects.filter(source="investments").values_list("pk", flat=True)), posts)

    def interest_command(self, **changes):
        return {"action": "event", "data": {"kind": "interest", "account_id": str(self.broker.pk),
            "trade_date": "2026-11-01", "currency": "UAH", "gross": "1000", "withheld": "150",
            "source_country": "US", **changes}}

    def assert_interest_posts(self, event, expected):
        posts = Transaction.objects.filter(metadata__investment_event_id=str(event.pk))
        self.assertEqual(set((p.metadata["posting_key"], p.type, str(p.amount.normalize()), p.currency,
                              p.date.isoformat()) for p in posts), expected)
        for post in posts:
            self.assertIsNone(post.account_id)
            self.assertEqual(Decimal(post.metadata["primary_cash_effect"]), 0)
        self.source.refresh_from_db()
        self.assertEqual(self.source.balance, Decimal("500"))

    def test_interest_confirm_retry_edit_delete_reconciles_journal_without_primary_cash(self):
        command = self.interest_command()
        draft = prepare(self.user.pk, command)
        self.assertFalse(self.scope.events.exists())
        self.assertFalse(Transaction.objects.filter(source="investments").exists())
        result = commit(self.user.pk, draft, idempotency_key="interest-confirm")
        event = self.scope.events.get()
        expected = {("interest_gross", "income", "1E+3", "UAH", "2026-11-01"),
                    ("interest_withheld", "expense", "1.5E+2", "UAH", "2026-11-01")}
        self.assert_interest_posts(event, expected)
        self.assertEqual(Decimal(state(self.user.pk)["cash"][str(self.broker.pk)]["UAH"]), Decimal("850"))
        ids = set(Transaction.objects.values_list("pk", flat=True))
        self.assertEqual(commit(self.user.pk, draft, idempotency_key="interest-confirm"), result)
        self.assertEqual(set(Transaction.objects.values_list("pk", flat=True)), ids)
        update = self.interest_command(gross="2000", withheld="0")
        update.update(event_id=str(event.pk), expected_event_revision=event.revision)
        commit(self.user.pk, prepare(self.user.pk, update), idempotency_key="interest-edit")
        self.assert_interest_posts(event, {("interest_gross", "income", "2E+3", "UAH", "2026-11-01")})
        self.assertEqual(Decimal(state(self.user.pk)["cash"][str(self.broker.pk)]["UAH"]), Decimal("2000"))
        self.assertEqual(Transaction.all_objects.filter(pk__in=ids, is_deleted=True).count(), 2)
        event.refresh_from_db()
        delete = {"action":"event_delete", "event_id":str(event.pk),
                  "expected_event_revision":event.revision, "data":deepcopy(event.payload)}
        commit(self.user.pk, prepare(self.user.pk, delete), idempotency_key="interest-delete")
        self.assert_interest_posts(event, set())
        self.assertEqual(state(self.user.pk)["cash"].get(str(self.broker.pk), {}), {})

    def test_interest_import_native_currencies_dates_fee_and_repeat_reconciliation(self):
        self.broker.cash_mode = "incomplete"
        self.broker.save(update_fields=["cash_mode"])
        row = self.interest_command(currency="USD", gross="25", withheld="3", withheld_currency="EUR",
            withheld_date="2026-11-02", fees=[{"amount":"2", "currency":"GBP", "paid_date":"2026-11-03"}])["data"]
        row["id"] = "interest-native-import"
        command = {"action":"import", "data":{"package":{"events":[row]}}}
        draft = prepare(self.user.pk, command)
        self.assertFalse(self.scope.events.exists())
        commit(self.user.pk, draft, idempotency_key="interest-import-1")
        event = self.scope.events.get()
        expected = {("interest_gross", "income", "25", "USD", "2026-11-01"),
                    ("interest_withheld", "expense", "3", "EUR", "2026-11-02"),
                    ("fee:0", "expense", "2", "GBP", "2026-11-03")}
        self.assert_interest_posts(event, expected)
        cash = state(self.user.pk)["cash"][str(self.broker.pk)]
        self.assertEqual({k:Decimal(v) for k,v in cash.items()}, {"USD":Decimal("25"), "EUR":Decimal("-3"), "GBP":Decimal("-2")})
        ids = set(Transaction.objects.values_list("pk", flat=True))
        commit(self.user.pk, prepare(self.user.pk, command), idempotency_key="interest-import-2")
        self.assertEqual(self.scope.events.count(), 1)
        self.assertEqual(set(Transaction.objects.values_list("pk", flat=True)), ids)
        self.sync(event)
        self.assert_interest_posts(event, expected)
