from django.test import TestCase

from accounts.models import Account
from transactions.models import Transaction
from users.models import TelegramUser

from investments import services
from investments.capital import capital_snapshot
from investments.models import InvestmentAccount, InvestmentEvent, InvestmentScope
from investments.money import DomainError


class InvestmentDemoIsolationTests(TestCase):
    def setUp(self):
        self.user = TelegramUser.objects.create(tg_user_id=853001, first_name="Tester")
        self.other = TelegramUser.objects.create(tg_user_id=853002, first_name="Partner")
        self.wallet = Account.objects.create(tg_user=self.user, label="Real wallet", currency="USD", balance="90")
        self.real = InvestmentScope.objects.create(owner_user_id=self.user.pk)
        self.real_account = self.make_broker(self.real, "Real broker")

    def make_broker(self, scope, name):
        return InvestmentAccount.objects.create(
            scope=scope, owner_user_id=scope.owner_user_id, name=name, cash_mode="complete",
        )

    def test_demo_projection_is_distinct_from_real_personal_scope_and_partner(self):
        from investments.demo import demo_context

        demo = InvestmentScope.objects.create(owner_user_id=self.user.pk, is_demo=True)
        other_demo = InvestmentScope.objects.create(owner_user_id=self.other.pk, is_demo=True)
        self.make_broker(demo, "Demo one")
        self.make_broker(other_demo, "Demo two")
        with demo_context(self.user.pk) as ready:
            self.assertTrue(ready)
            for cached in [True, True, False]:
                demo_state = services.state(self.user.pk, cached=cached)
                self.assertEqual([row["name"] for row in demo_state["accounts"]], ["Demo one"])
                self.assertEqual(demo_state["ledger_accounts"], [])
                self.assertEqual(demo_state["legacy_accounts"], [])
            with self.assertRaises(DomainError):
                services.state(self.other.pk)
            with self.assertRaises(DomainError):
                services.state(self.user.pk, family_id=10)
        normal = services.state(self.user.pk)
        self.assertEqual([row["name"] for row in normal["accounts"]], ["Real broker"])
        self.assertEqual([row["name"] for row in normal["ledger_accounts"]], ["Real wallet"])
        with capital_snapshot(self.user.pk) as capital:
            self.assertEqual(capital["account_count"], 1)

    def test_missing_demo_is_not_created_and_never_uses_real_scope(self):
        from investments.demo import demo_context

        with demo_context(self.user.pk) as ready:
            self.assertFalse(ready)
            with self.assertRaises(DomainError):
                services.state(self.user.pk)
        self.assertEqual(InvestmentScope.objects.count(), 1)

    def test_demo_writes_stay_in_demo_and_never_use_real_funding_or_postings(self):
        from investments.demo import demo_context

        scope = InvestmentScope.objects.create(owner_user_id=self.user.pk, is_demo=True)
        broker = self.make_broker(scope, "Demo")
        deposit = {"action": "event", "data": {"account_id": str(broker.pk), "kind": "deposit",
            "trade_date": "2025-01-02", "currency": "USD", "amount": "15"}}
        fees = [{"amount": "1", "currency": "USD", "payer": "broker"}]
        with demo_context(self.user.pk) as ready:
            self.assertTrue(ready)
            for action in (
                {**deposit, "data": {**deposit["data"], "source_account_id": self.wallet.pk}},
                {**deposit, "data": {**deposit["data"], "account_id": str(self.real_account.pk)}},
                {"action": "account", "data": {"name": "Not linked", "linked_account_id": self.wallet.pk}},
            ):
                with self.assertRaises(DomainError):
                    services.prepare(self.user.pk, action)
            prepared = services.prepare(self.user.pk, {**deposit, "data": {**deposit["data"], "fees": fees}})
            services.commit(self.user.pk, prepared, key="local-demo-deposit")
            self.assertEqual(services.state(self.user.pk)["cash"][str(broker.pk)]["USD"], "14")
        self.assertEqual(InvestmentEvent.objects.filter(scope=scope).count(), 1)
        self.assertFalse(InvestmentEvent.objects.filter(scope=self.real).exists())
        self.assertFalse(Transaction.all_objects.filter(tg_user_id=self.user.pk).exists())
        self.wallet.refresh_from_db()
        self.assertEqual(self.wallet.balance, 90)
