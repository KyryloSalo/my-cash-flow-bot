"""Synthetic PostgreSQL acceptance for the primary/broker capital boundary."""
from datetime import date, timedelta
from decimal import Decimal
from unittest.mock import patch

from django.db import connection
from django.test import TestCase
from django.utils import timezone

from accounts.models import Account
from investments.capital import capital_snapshot, merge_capital_rows
from investments.models import InvestmentAccount, InvestmentScope, Instrument, PriceSnapshot
from investments.services import commit, prepare
from investments.tests.finance_fixtures import ensure_finance_schema
from miniapp.services import MiniAppFinanceScope, build_accounts_preview
from users.models import TelegramUser


class InvestmentCapitalTests(TestCase):
    @classmethod
    def setUpClass(cls):
        ensure_finance_schema()
        super().setUpClass()

    def setUp(self):
        self.user = TelegramUser.objects.create(tg_user_id=786001, base_currency="UAH", lang="uk")
        self.user._miniapp_finance_scope = MiniAppFinanceScope("personal", self.user.pk)
        self.scope = InvestmentScope.objects.create(owner_user_id=self.user.pk)
        self.wallet = Account.objects.create(tg_user=self.user, label="Wallet", currency="UAH",
                                             balance="500", account_type="main")
        self.broker = InvestmentAccount.objects.create(scope=self.scope, owner_user_id=self.user.pk,
            name="Broker", cash_mode="complete", linked_account_id=self.wallet.pk,
            opening_cash=[{"date": "2025-01-01", "currency": "UAH", "amount": "100"}])
        self.instrument = Instrument.objects.create(scope=self.scope, owner_user_id=self.user.pk,
                                                    name="Synthetic stock", asset_type="stock")
        self.number = 0
        # Current FX provider availability is a separate contract, not a network
        # prerequisite for these same-currency accounting assertions.
        self.fx = patch("miniapp.services.get_latest_rates", return_value=None)
        self.fx.start()
        self.addCleanup(self.fx.stop)

    def event(self, kind, **data):
        self.number += 1
        payload = {"kind": kind, "account_id": str(self.broker.pk), "trade_date": "2025-01-02",
                   "currency": "UAH", "sequence": self.number, **data}
        draft = prepare(self.user.pk, {"action": "event", "data": payload})
        return commit(self.user.pk, draft, idempotency_key=f"capital-{self.number}")

    def quote(self, price="40", day=None):
        return PriceSnapshot.objects.create(scope=self.scope, owner_user_id=self.user.pk,
            instrument=self.instrument, currency="UAH", price=price, price_date=day or date.today())

    def capital(self):
        with capital_snapshot(self.user.pk) as capital:
            return capital

    def economic_value(self, capital):
        """Same-currency conservation oracle, not an ordinary preview response."""
        self.wallet.refresh_from_db()
        rows = merge_capital_rows(
            [{"currency": "UAH", "total": self.wallet.balance}], capital["rows"])
        self.assertEqual([row["currency"] for row in rows], ["UAH"])
        return rows[0]["total"]

    def test_compact_db_projection_matches_full_without_event_models(self):
        from investments.models import InvestmentEvent
        from investments.services import _replay
        self.event("buy", instrument_id=str(self.instrument.pk), quantity="1.25", price="40",
                   raw_source={"price": "9999", "quantity": "9999"})
        self.event("sell", instrument_id=str(self.instrument.pk), quantity="0.25", price="50")
        full = _replay(self.scope, as_of=date.today())
        with patch.object(InvestmentEvent, "from_db", wraps=InvestmentEvent.from_db) as constructed:
            compact = _replay(self.scope, as_of=date.today(), include_audit=False)
        self.assertEqual(constructed.call_count, 0)
        for key in ("positions", "cash", "warnings", "cash_modes"):
            self.assertEqual(compact[key], full[key])

    def test_live_opening_cash_invalidates_compact_replay_without_balance_writes(self):
        from investments import services as accounting
        self.quote()
        self.event("buy", instrument_id=str(self.instrument.pk), quantity="1", price="40")
        primary_before = list(Account.objects.values_list("pk", "balance"))
        original_opening = self.broker.opening_cash[0]["amount"]
        with patch("investments.services._replay", wraps=accounting._replay) as replayed:
            first = self.capital()
            self.broker.opening_cash = [{**self.broker.opening_cash[0], "amount": "120"}]
            self.broker.save(update_fields=["opening_cash"])
            second = self.capital()
        self.assertEqual(replayed.call_count, 2)
        self.assertTrue(all(call.kwargs.get("include_audit") is False for call in replayed.call_args_list))
        self.assertEqual(Decimal(second["totals"]["UAH"])
                         - Decimal(first["totals"]["UAH"]),
                         Decimal("120") - Decimal(original_opening))
        self.assertEqual(list(Account.objects.values_list("pk", "balance")), primary_before)

    def test_unchanged_capital_reuses_replay_but_refreshes_quotes_and_primary_balances(self):
        from investments import services as accounting
        self.event("buy", instrument_id=str(self.instrument.pk), quantity="1", price="40")
        quote = self.quote("40")
        with patch("investments.services._replay", wraps=accounting._replay) as replayed:
            first = self.capital()
            first_primary = Decimal(self.wallet.balance)
            quote.price = Decimal("50")
            quote.save(update_fields=["price"])
            self.wallet.balance = Decimal("700")
            self.wallet.save(update_fields=["balance"])
            second = self.capital()
        self.assertEqual(replayed.call_count, 1)
        self.assertEqual(Decimal(second["totals"]["UAH"])
                         - Decimal(first["totals"]["UAH"]), Decimal("10"))
        self.wallet.refresh_from_db()
        self.assertEqual(self.wallet.balance - first_primary, Decimal("200"))
        self.assertEqual(self.wallet.balance + Decimal(second["totals"]["UAH"])
                         - first_primary - Decimal(first["totals"]["UAH"]), Decimal("210"))

    def test_confirmed_event_invalidates_capital_replay(self):
        self.quote("40")
        before = self.capital()
        self.assertEqual(before["positions"], [])
        self.event("buy", instrument_id=str(self.instrument.pk), quantity="1", price="40")
        after = self.capital()
        self.assertEqual(Decimal(after["positions"][0]["quantity"]), Decimal("1"))
        self.assertEqual(Decimal(after["cash"][0]["amount"]), Decimal("60"))
        self.assertEqual(self.economic_value(before), self.economic_value(after))

    def test_primary_plus_opening_broker_cash_is_reported_once_without_balance_writes(self):
        before = list(Account.objects.values_list("pk", "balance"))
        result = self.capital()
        self.assertEqual(self.economic_value(result), Decimal("600"))
        self.assertEqual(result["totals"]["UAH"], "100")
        self.assertEqual(list(Account.objects.values_list("pk", "balance")), before)

    def test_105_source_debit_100_broker_credit_and_5_fee_reduce_reported_capital_by_5(self):
        self.wallet.balance = Decimal("105")
        self.wallet.save(update_fields=["balance"])
        self.broker.opening_cash = []
        self.broker.save(update_fields=["opening_cash"])
        before = self.economic_value(self.capital())
        self.event("deposit", amount="100", source_amount="105", source_currency="UAH",
                   fees=[{"amount": "5", "currency": "UAH", "payer": "source"}])
        after = self.economic_value(self.capital())
        self.wallet.refresh_from_db()
        self.assertEqual(self.wallet.balance, Decimal("0"))
        self.assertEqual(after, Decimal("100"))
        self.assertEqual(after - before, Decimal("-5"))

    def test_buy_conserves_capital_and_never_debits_the_primary_account_twice(self):
        self.quote()
        self.event("buy", instrument_id=str(self.instrument.pk), quantity="1", price="40")
        result = self.capital()
        self.wallet.refresh_from_db()
        self.assertEqual(self.wallet.balance, Decimal("500"))
        self.assertEqual(self.economic_value(result), Decimal("600"))
        capital = result
        self.assertEqual(capital["positions"][0]["market_value"], "40.000000000000000000")
        self.assertIsInstance(capital["positions"][0]["unrealized_pnl"], str)
        self.assertEqual(Decimal(capital["positions"][0]["unrealized_pnl"]), Decimal("0"))
        self.assertNotIn("taxable_profit", capital)

    def test_missing_price_does_not_silently_replace_market_value_with_cost_or_zero(self):
        self.event("buy", instrument_id=str(self.instrument.pk), quantity="1", price="40")
        result = self.capital()
        self.assertEqual(result["status"], "unpriced")
        self.assertIn("unpriced_positions", result["warnings"])
        position = result["positions"][0]
        self.assertIsNone(position["market_value"])
        self.assertIsNone(position["unrealized_pnl"])
        self.assertEqual(position["valuation_status"], "missing")

    def test_quote_changes_market_capital_but_not_realized_tax_or_fifo(self):
        from investments.policies import policy_for_year
        from investments.services import state as investment_state
        from investments.tax import annual_tax

        self.instrument.tax_classification = "ordinary-stock"
        self.instrument.save(update_fields=["tax_classification"])
        self.event("buy", instrument_id=str(self.instrument.pk), quantity="2", price="40")
        self.event("sell", instrument_id=str(self.instrument.pk), quantity="1", price="6000")
        quote = self.quote("50")

        def tax_and_state():
            state = investment_state(self.user.pk)
            tax = annual_tax(state["replay"], 2025, policy_for_year(2025),
                             instruments=state["instruments"], history_confirmed=True,
                             today="2026-10-29")
            return tax, state

        before_tax, before_state = tax_and_state()
        before_capital = self.economic_value(self.capital())
        self.assertGreater(Decimal(before_tax["total_due"]), Decimal("0"))
        quote.price = Decimal("75")
        quote.save(update_fields=["price"])
        after_tax, after_state = tax_and_state()
        after_capital = self.economic_value(self.capital())
        self.assertEqual(after_capital - before_capital, Decimal("25"))
        self.assertEqual(before_tax, after_tax)
        self.assertEqual(before_state["events"], after_state["events"])
        self.assertEqual(before_state["replay"], after_state["replay"])

    def test_future_quote_is_not_a_current_valuation_and_old_quote_is_explicitly_stale(self):
        self.event("buy", instrument_id=str(self.instrument.pk), quantity="1", price="40")
        self.quote("999", date.today() + timedelta(days=1))
        self.assertEqual(self.capital()["status"], "unpriced")
        self.quote("45", date.today() - timedelta(days=1))
        result = self.capital()
        self.assertEqual(result["positions"][0]["valuation_status"], "stale")
        self.assertEqual(result["status"], "stale")
        self.assertIn("dated_market_prices", result["warnings"])
        self.assertEqual(self.economic_value(result), Decimal("605"))
        self.assertEqual(result["positions"][0]["price_date"],
                         (date.today() - timedelta(days=1)).isoformat())

    def test_incomplete_history_is_not_a_verified_total_even_with_positive_cash(self):
        self.broker.cash_mode = "incomplete"
        self.broker.save(update_fields=["cash_mode"])
        result = self.capital()
        self.assertEqual(result["status"], "incomplete")
        self.assertIn("incomplete_cash_history", result["warnings"])

    def test_archive_does_not_erase_existing_cash_or_make_another_users_assets_visible(self):
        self.broker.archived_at = timezone.now()
        self.broker.save(update_fields=["archived_at"])
        stranger = InvestmentScope.objects.create(owner_user_id=786002)
        InvestmentAccount.objects.create(scope=stranger, owner_user_id=786002, name="Private other",
            cash_mode="complete", opening_cash=[{"date": "2025-01-01", "currency": "UAH", "amount": "9999"}])
        self.assertEqual(self.economic_value(self.capital()), Decimal("600"))

    def test_unresolved_legacy_is_preserved_but_not_invented_as_broker_cash(self):
        legacy = Account.objects.create(tg_user=self.user, label="Old aggregate", currency="UAH",
                                        balance="100", account_type="investment")
        result = self.capital()
        legacy.refresh_from_db()
        self.assertEqual(legacy.balance, Decimal("100"))
        self.assertTrue(legacy.is_active)
        from investments.ledger import legacy_investment_accounts
        legacy_rows = legacy_investment_accounts(self.user.pk)
        self.assertEqual([row["id"] for row in legacy_rows if row["id"] == legacy.pk], [legacy.pk])
        self.assertEqual(next(row["value"] for row in legacy_rows if row["id"] == legacy.pk), Decimal("100"))
        self.assertEqual(result["positions"], [])
        self.assertEqual(result["totals"], {"UAH": "100"})
        self.assertEqual([row["account_id"] for row in result["cash"]], [str(self.broker.pk)])
        # Legacy aggregates remain ordinary finance rows, not projected broker
        # assets; the caller must not present their sum as a verified valuation.
        ordinary = build_accounts_preview(self.user)
        self.assertEqual(ordinary["total_balance"]["value"], "600.00")
        self.assertNotIn("investment_capital", ordinary)

    def test_current_capital_excludes_future_events_from_cash_and_positions(self):
        self.event("deposit", amount="20", source_account_id=None, trade_date="2026-01-06")
        self.event("buy", instrument_id=str(self.instrument.pk), quantity="1", price="40",
                   trade_date="2026-01-06")
        self.quote("45", date(2026, 1, 5))
        with patch("investments.capital.timezone.localdate", return_value=date(2026, 1, 5)):
            result = self.capital()
        capital = result
        self.assertEqual(Decimal(capital["totals"]["UAH"]), Decimal("100"))
        self.assertEqual(Decimal(capital["cash"][0]["amount"]), Decimal("100"))
        self.assertEqual(capital["positions"], [])
        self.assertIn("future_events_require_review", capital["warnings"])
        self.assertEqual(result["status"], "incomplete")

    def test_current_capital_excludes_future_opening_cash(self):
        self.broker.opening_cash[0]["date"] = "2026-01-06"
        self.broker.save(update_fields=["opening_cash"])
        with patch("investments.capital.timezone.localdate", return_value=date(2026, 1, 5)):
            result = self.capital()
        capital = result
        self.assertEqual(capital["totals"], {})
        self.assertEqual(capital["cash"], [])
        self.assertIn("future_opening_cash_requires_review", capital["warnings"])
        self.assertEqual(result["status"], "incomplete")
        with patch("investments.capital.timezone.localdate", return_value=date(2026, 1, 6)):
            next_day = self.capital()
        self.assertEqual(Decimal(next_day["cash"][0]["amount"]), Decimal("100"))
        self.assertEqual(self.economic_value(next_day), Decimal("600"))

    def test_quote_currency_matches_position_instead_of_latest_other_listing(self):
        self.event("buy", instrument_id=str(self.instrument.pk), quantity="1", price="40")
        self.quote("45", date(2026, 1, 4))
        PriceSnapshot.objects.create(
            scope=self.scope, owner_user_id=self.user.pk,
            instrument=self.instrument, price="2", currency="EUR",
            price_date=date(2026, 1, 5), source="Other exchange, EUR listing",
        )
        with patch("investments.capital.timezone.localdate", return_value=date(2026, 1, 5)):
            result = self.capital()
        capital = result
        self.assertEqual(Decimal(capital["totals"]["UAH"]), Decimal("105"))
        self.assertNotIn("EUR", capital["totals"])
        position = capital["positions"][0]
        self.assertEqual(position["currency"], "UAH")
        self.assertEqual(Decimal(position["market_value"]), Decimal("45"))
        self.assertEqual(Decimal(position["unrealized_pnl"]), Decimal("5"))

    def test_foreign_listing_without_native_quote_stays_unpriced(self):
        self.event("buy", instrument_id=str(self.instrument.pk), quantity="1", price="40")
        quote = self.quote("2", date(2026, 1, 5))
        quote.currency = "EUR"
        quote.save(update_fields=["currency"])
        with patch("investments.capital.timezone.localdate", return_value=date(2026, 1, 5)):
            result = self.capital()
        capital = result
        self.assertEqual(capital["positions"][0]["valuation_status"], "missing")
        self.assertIsNone(capital["positions"][0]["market_value"])
        self.assertNotIn("EUR", capital["totals"])
        self.assertEqual(result["status"], "unpriced")

    def test_no_broker_retains_the_existing_primary_account_contract(self):
        self.broker.delete()
        result = self.capital()
        self.assertEqual(self.economic_value(result), Decimal("500"))
        self.assertEqual(result["status"], "empty")
        ordinary = build_accounts_preview(self.user)
        self.assertEqual(ordinary["total_balance"]["value"], "500.00")
        self.assertNotIn("investment_capital", ordinary)

    def test_full_sale_with_a_quote_commits_without_positive_quantity_valuation_error(self):
        self.event("buy", instrument_id=str(self.instrument.pk), quantity="1", price="40")
        self.quote("50", date(2025, 1, 3))
        self.event("sell", instrument_id=str(self.instrument.pk), quantity="1", price="50",
                   trade_date="2025-01-03")
        result = self.capital()
        self.assertEqual(result["positions"], [])
        self.assertEqual(Decimal(result["totals"]["UAH"]), Decimal("110"))
        self.assertEqual(self.economic_value(result), Decimal("610"))

    def test_real_and_demo_holdings_do_not_contaminate_ordinary_preview(self):
        from investments.demo import demo_context
        from investments.services import state

        # Keep the ordinary wallet fixed while changing real portfolio economics.
        ordinary_before = build_accounts_preview(self.user)
        primary_before = list(Account.objects.order_by("pk").values())
        self.assertEqual(ordinary_before["total_balance"]["value"], "500.00")
        self.assertNotIn("investment_capital", ordinary_before)
        self.event("buy", instrument_id=str(self.instrument.pk), quantity="1", price="40")
        self.quote("75")
        real_before = self.capital()
        self.assertEqual(real_before["totals"], {"UAH": "135.000000000000000000"})
        self.assertEqual(build_accounts_preview(self.user), ordinary_before)

        # Shared actual holdings are independent of both the personal actual
        # portfolio and the server-selected personal demo namespace.
        family_id = 786003
        with connection.cursor() as cursor:
            cursor.execute("INSERT INTO families (id,name,owner_user_id,status,created_at,updated_at) VALUES (%s,%s,%s,'active',NOW(),NOW())",
                           [family_id, "Synthetic shared capital", self.user.pk])
            cursor.execute("INSERT INTO family_members (family_id,user_id,role,status,created_at,updated_at) VALUES (%s,%s,'owner','active',NOW(),NOW())",
                           [family_id, self.user.pk])
        shared = InvestmentScope.objects.create(owner_user_id=self.user.pk, family_id=family_id)
        InvestmentAccount.objects.create(
            scope=shared, owner_user_id=self.user.pk, name="Actual shared broker", cash_mode="complete",
            opening_cash=[{"date": "2025-01-01", "currency": "UAH", "amount": "777"}])
        with capital_snapshot(self.user.pk, family_id=family_id) as shared_before:
            self.assertEqual(shared_before["totals"], {"UAH": "777"})
        self.assertEqual(self.capital(), real_before)

        demo = InvestmentScope.objects.create(owner_user_id=self.user.pk, is_demo=True)
        demo_broker = InvestmentAccount.objects.create(
            scope=demo, owner_user_id=self.user.pk, name="Isolated demo", cash_mode="complete",
            opening_cash=[{"date": "2025-01-01", "currency": "UAH", "amount": "9999"}])
        with demo_context(self.user.pk) as ready:
            self.assertTrue(ready)
            self.assertEqual(state(self.user.pk)["cash"][str(demo_broker.pk)]["UAH"], "9999")
            self.assertEqual(build_accounts_preview(self.user), ordinary_before)
            self.assertEqual(self.capital(), real_before)
            with capital_snapshot(self.user.pk, family_id=family_id) as shared_during_demo:
                self.assertEqual(shared_during_demo, shared_before)
            demo_broker.opening_cash[0]["amount"] = "19999"
            demo_broker.save(update_fields=["opening_cash"])
            self.assertEqual(state(self.user.pk, cached=False)["cash"][str(demo_broker.pk)]["UAH"], "19999")
            self.assertEqual(self.capital(), real_before)
            self.assertEqual(build_accounts_preview(self.user), ordinary_before)
        self.assertEqual(self.capital(), real_before)
        with capital_snapshot(self.user.pk, family_id=family_id) as shared_after:
            self.assertEqual(shared_after, shared_before)
        self.assertEqual(build_accounts_preview(self.user), ordinary_before)
        self.assertEqual(list(Account.objects.order_by("pk").values()), primary_before)
