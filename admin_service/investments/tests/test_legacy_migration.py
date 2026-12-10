"""Non-destructive installation over pre-existing legacy finance rows."""
from datetime import date
from decimal import Decimal
from unittest.mock import patch

from django.db import connection
from django.db.migrations.executor import MigrationExecutor
from django.test import TransactionTestCase

from accounts.models import Account
from investments.capital import capital_snapshot
from investments.models import IdempotencyReceipt, Instrument, InvestmentAccount, InvestmentEvent, InvestmentScope
from investments.tests.finance_fixtures import ensure_finance_schema
from miniapp.services import MiniAppFinanceScope, build_accounts_preview
from transactions.models import Transaction
from users.models import TelegramUser


class LegacyInstallMigrationTests(TransactionTestCase):
    @classmethod
    def setUpClass(cls):
        ensure_finance_schema()
        super().setUpClass()

    def test_install_preserves_legacy_assets_and_history_without_inventing_cost(self):
        owners = (99150151, 99150152)
        executor = MigrationExecutor(connection)
        latest = executor.loader.graph.leaf_nodes()
        plan = executor.migration_plan([("investments", None)])
        self.assertTrue(plan)
        self.assertEqual({migration.app_label for migration, _ in plan}, {"investments"})

        def clean_legacy():
            Transaction.all_objects.filter(tg_user_id__in=owners).delete()
            Account.objects.filter(tg_user_id__in=owners).delete()
            with connection.cursor() as cursor:
                cursor.execute("DELETE FROM family_members WHERE family_id = %s", [8151])
                cursor.execute("DELETE FROM families WHERE id = %s", [8151])
            TelegramUser.objects.filter(pk__in=owners).delete()

        self.addCleanup(clean_legacy)
        try:
            executor.migrate([("investments", None)])
            self.assertNotIn(InvestmentScope._meta.db_table, connection.introspection.table_names())
            user = TelegramUser.objects.create(tg_user_id=owners[0], base_currency="UAH", lang="uk")
            TelegramUser.objects.create(tg_user_id=owners[1], base_currency="UAH", lang="uk")
            with connection.cursor() as cursor:
                cursor.execute("INSERT INTO families (id,name,owner_user_id,status,created_at,updated_at) VALUES (%s,%s,%s,'active',NOW(),NOW())",
                               [8151, "Existing synthetic family", owners[0]])
                for owner, role in zip(owners, ("owner", "member")):
                    cursor.execute("INSERT INTO family_members (family_id,user_id,role,status,created_at,updated_at) VALUES (%s,%s,%s,'active',NOW(),NOW())",
                                   [8151, owner, role])
            wallet = Account.objects.create(tg_user_id=owners[0], label="Existing wallet", currency="UAH",
                                            account_type="cash", starting_balance=Decimal("407.50"), balance=Decimal("400"))
            Account.objects.create(tg_user_id=owners[0], label="Existing aggregate", currency="UAH",
                                   account_type="crypto", starting_balance=Decimal("125"), balance=Decimal("125"))
            Account.objects.create(tg_user_id=owners[0], family_id=8151, label="Existing family aggregate",
                                   currency="UAH", account_type="crypto", starting_balance=Decimal("75"), balance=Decimal("75"))
            Account.objects.create(tg_user_id=owners[1], label="Other owner aggregate", currency="EUR",
                                   account_type="crypto", starting_balance=Decimal("50"), balance=Decimal("50"))
            Transaction.all_objects.create(tg_user_id=owners[0], account=wallet, date=date(2025, 1, 2),
                                           type="expense", amount=Decimal("7.50"), currency="UAH", source="synthetic")
            accounts_before = list(Account.objects.filter(tg_user_id__in=owners).order_by("pk").values())
            history_before = list(Transaction.all_objects.filter(tg_user_id__in=owners).order_by("pk").values())
            expected = sum((row["balance"] for row in accounts_before
                            if row["tg_user_id"] == owners[0] and row["family_id"] is None), Decimal("0"))
            MigrationExecutor(connection).migrate(latest)
            self.assertEqual(accounts_before, list(Account.objects.filter(tg_user_id__in=owners).order_by("pk").values()))
            self.assertEqual(history_before, list(Transaction.all_objects.filter(tg_user_id__in=owners).order_by("pk").values()))
            user._miniapp_finance_scope = MiniAppFinanceScope("personal", user.pk)
            with patch("miniapp.services.get_latest_rates", return_value=None):
                preview = build_accounts_preview(user)
            self.assertEqual(Decimal(preview["total_balance"]["value"]), expected)
            self.assertNotIn("investment_capital", preview)
            with capital_snapshot(user.pk) as capital:
                self.assertEqual(capital["status"], "empty")
                self.assertEqual(capital["cash"], [])
                self.assertEqual(capital["positions"], [])
                self.assertEqual(capital["totals"], {})
            user._miniapp_finance_scope = MiniAppFinanceScope("family", user.pk, 8151, "owner")
            with patch("miniapp.services.get_latest_rates", return_value=None):
                family_preview = build_accounts_preview(user)
            family_total = sum((row["balance"] for row in accounts_before if row["family_id"] == 8151), Decimal("0"))
            self.assertEqual(Decimal(family_preview["total_balance"]["value"]), family_total)
            self.assertNotIn("investment_capital", family_preview)
            with capital_snapshot(user.pk, family_id=8151) as capital:
                self.assertEqual(capital["status"], "empty")
                self.assertEqual(capital["cash"], [])
                self.assertEqual(capital["positions"], [])
                self.assertEqual(capital["totals"], {})
            for model in (InvestmentScope, InvestmentAccount, Instrument, InvestmentEvent, IdempotencyReceipt):
                self.assertEqual(model.objects.count(), 0, f"Migration invented {model.__name__} records")
        finally:
            MigrationExecutor(connection).migrate(latest)
