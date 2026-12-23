"""Synthetic rates from the agreed specification; never live NBU fixtures."""
from copy import deepcopy
from decimal import Decimal
import unittest

from investments.engine import DomainError, _InsufficientCash, annual_tax, replay


def rate(day, currency, value):
    return {f"{day}|{currency}": {"value": value, "requested_date": day,
            "effective_date": day, "source": "synthetic-test", "id": f"{day}-{currency}"}}


def event(identifier, kind, day, **fields):
    return {"id": identifier, "kind": kind, "trade_date": day, "sequence": 1,
            "account_id": "broker-a", "currency": "USD", **fields}


def trade(identifier, kind, day, quantity, price, fee="0", **fields):
    return event(identifier, kind, day, instrument_id="security-1", quantity=quantity,
                 price=price, fees=[{"amount": fee, "currency": "USD", "category": "broker",
                                     "capitalizable": True, "paid_date": day}], **fields)


RATES = {**rate("2025-01-01", "USD", "40"), **rate("2025-02-01", "USD", "42"),
         **rate("2026-01-01", "USD", "44")}
TRADES = [trade("buy-a", "buy", "2025-01-01", "2", "100", "2"),
          trade("buy-b", "buy", "2025-02-01", "3", "120", "3"),
          trade("sell-a", "sell", "2026-01-01", "3", "150", "3")]
POLICY = {"id": "synthetic-historical-v1", "year": 2026, "verified": True,
          "pit_rate": "0.18", "levy_rate": "0.05", "dividend_pit_rate": "0.09",
          "allow_direct_fees": True, "carry_loss_pit": True, "carry_loss_levy": True,
          "tax_lot_scope": "account_instrument_currency", "exempt_sales_threshold": "0",
          "template_status": "verified-test", "foreign_credit": "documented_per_income"}


class EngineTests(unittest.TestCase):
    def assertMoney(self, actual, expected):
        self.assertEqual(Decimal(str(actual)), Decimal(expected))

    def test_fifo_cross_year_partial_and_exact_money(self):
        result = replay(TRADES, RATES)
        sale = result["events"]["sell-a"]
        for field, expected in {"gross_uah": "19800", "fee_uah": "132", "net_uah": "19668",
                                "cost_uah": "13162", "profit_uah": "6506"}.items():
            self.assertMoney(sale[field], expected)
        self.assertEqual([(a["buy_id"], Decimal(a["quantity"])) for a in sale["allocations"]],
                         [("buy-a", Decimal("2")), ("buy-b", Decimal("1"))])
        position = result["positions"][0]
        self.assertMoney(position["quantity"], "2")
        self.assertMoney(position["cost_currency"], "242")
        self.assertMoney(position["cost_uah"], "10164")
        self.assertMoney(result["cash"]["broker-a"]["USD"], "-118")
        tax = annual_tax(result, 2026, POLICY, history_confirmed=True, today="2027-02-01")
        for field, expected in {"taxable_base": "6506", "pit": "1171.08", "levy": "325.30",
                                "total_due": "1496.38", "f1_gross": "19800", "f1_cost": "13294"}.items():
            self.assertMoney(tax[field], expected)

    def test_fixture_dividend_credit_is_never_automatic(self):
        dividend = event("div", "dividend", "2026-01-01", instrument_id="security-1", gross="100",
                         withheld="15", withheld_currency="USD", source_country="US", fees=[])
        result = replay([dividend], RATES)
        self.assertMoney(result["cash"]["broker-a"]["USD"], "85")
        tax = annual_tax(result, 2026, POLICY, history_confirmed=True, today="2027-01-01")
        self.assertMoney(tax["dividend_gross"], "4400")
        self.assertMoney(tax["foreign_withheld"], "660")
        self.assertMoney(tax["foreign_credit"], "0")
        self.assertMoney(tax["total_due"], "616")
        dividend.update(credit_status="confirmed", credit_limit_uah="396", credit_document_id="fixture-certificate", credit_country_eligible=True)
        tax = annual_tax(replay([dividend], RATES), 2026, POLICY, history_confirmed=True, today="2027-01-01")
        self.assertMoney(tax["foreign_credit"], "396")
        self.assertMoney(tax["total_due"], "220")

    def test_december_trade_keeps_tax_year_when_settlement_is_in_january(self):
        sale = trade("year-end", "sell", "2025-12-31", "1", "150",
                     settlement_date="2026-01-02")
        result = replay([TRADES[0], sale], {**RATES, **rate("2025-12-31", "USD", "44")})
        self.assertEqual(result["events"]["year-end"]["trade_date"], "2025-12-31")
        old_year = annual_tax(result, 2025, {**POLICY, "year": 2025, "id": "synthetic-2025"},
                              history_confirmed=True, today="2027-02-01")
        next_year = annual_tax(result, 2026, POLICY, history_confirmed=True, today="2027-02-01")
        self.assertMoney(old_year["f1_gross"], "6600")
        self.assertMoney(next_year["f1_gross"], "0")
        self.assertEqual([row["event_id"] for row in old_year["sales"]], ["year-end"])
        self.assertEqual(next_year["sales"], [])

    def test_missing_rate_is_pending_not_today_or_zero(self):
        result = replay(TRADES, {})
        self.assertIsNone(result["events"]["sell-a"]["profit_uah"])
        self.assertTrue(result["warnings"])
        self.assertMoney(result["positions"][0]["quantity"], "2")
        tax = annual_tax(result, 2026, POLICY)
        self.assertFalse(tax["complete"])
        self.assertIsNone(tax["total_due"])

    def test_nbu_snapshot_must_have_exact_effective_date(self):
        snapshot = rate("2025-01-01", "USD", "40")["2025-01-01|USD"]
        snapshot["source"] = "NBU"
        snapshot["effective_date"] = "2024-12-31"
        with self.assertRaises(DomainError) as caught:
            replay([TRADES[0]], {"2025-01-01|USD": snapshot})
        self.assertEqual(caught.exception.code, "invalid_rate")

    def test_confirmed_manual_override_may_document_prior_effective_date(self):
        snapshot = rate("2025-01-01", "USD", "40")["2025-01-01|USD"]
        snapshot.update(source="manual_override", effective_date="2024-12-31",
                        override=True, confirmed=True)
        result = replay([TRADES[0]], {"2025-01-01|USD": snapshot})
        self.assertMoney(result["positions"][0]["cost_uah"], "8080")

    def test_backdated_top_up_covers_future_trough_without_changing_first_rejection(self):
        rows = [event('open', 'deposit', '2026-12-02', amount='7371.5922292147'),
                trade('buy', 'buy', '2026-12-03', '10', '780.00'),
                trade('next', 'buy', '2026-12-04', '1', '780.00'),
                event('income', 'deposit', '2026-12-05', amount='2000')]
        saved = deepcopy(rows)
        with self.assertRaises(_InsufficientCash) as caught:
            replay(rows, {}, cash_mode='complete')
        exc = caught.exception
        self.assertEqual((exc.code, exc.event_id, exc.currency, exc.date),
                         ('insufficient_cash', 'buy', 'USD', '2026-12-03'))
        self.assertEqual(exc.shortfall, '1208.4077707853')
        with self.assertRaises(_InsufficientCash) as remaining:
            replay([event('low', 'deposit', '2026-12-01', amount='1208.40'), *rows], {}, cash_mode='complete')
        self.assertEqual(remaining.exception.date, '2026-12-04')
        ok = replay([event('fund', 'deposit', '2026-12-01', amount='1208.41'), *rows], {}, cash_mode='complete')
        self.assertMoney(ok['cash']['broker-a']['USD'], '2000.0022292147')
        self.assertEqual(rows, saved)

    def test_deficit_includes_later_fee_but_not_other_account_or_currency(self):
        unit = trade('buy', 'buy', '2026-12-02', '1', '70.00', '2.25')
        unit['fees'][0]['paid_date'] = '2026-12-05'
        rows = [unit, event('open', 'deposit', '2026-12-01', amount='60'),
                trade('other', 'buy', '2026-12-03', '1', '900', account_id='broker-b'),
                event('eur', 'withdrawal', '2026-12-04', currency='EUR', amount='500')]
        with self.assertRaises(_InsufficientCash) as caught:
            replay(rows, {}, cash_mode='complete')
        self.assertEqual((caught.exception.event_id, caught.exception.currency, caught.exception.shortfall),
                         ('buy', 'USD', '12.25'))

    def test_complete_cash_checks_each_currency(self):
        with self.assertRaises(DomainError) as caught:
            replay(TRADES, RATES, cash_mode="complete")
        self.assertEqual(caught.exception.code, "insufficient_cash")
        deposit = event("fund", "deposit", "2024-12-31", amount="1000")
        result = replay([deposit, *TRADES], RATES, cash_mode="complete")
        self.assertMoney(result["cash"]["broker-a"]["USD"], "882")
        self.assertMoney(result["events"]["sell-a"]["profit_uah"], "6506")

    def test_third_currency_fee_has_own_rate_and_cash(self):
        buy = trade("b", "buy", "2025-01-01", "1", "100")
        buy["fees"] = [{"amount": "2", "currency": "EUR", "paid_date": "2025-01-01",
                        "category": "broker", "capitalizable": True}]
        result = replay([buy], {**RATES, **rate("2025-01-01", "EUR", "43")})
        self.assertMoney(result["positions"][0]["cost_uah"], "4086")
        self.assertMoney(result["cash"]["broker-a"]["EUR"], "-2")
        self.assertMoney(result["cash"]["broker-a"]["USD"], "-100")

    def test_later_buy_cannot_cover_earlier_sell(self):
        with self.assertRaises(DomainError) as caught:
            replay([trade("s", "sell", "2025-01-01", "1", "10"), TRADES[1]], RATES)
        self.assertEqual(caught.exception.code, "oversell")

    def test_same_day_order_must_be_economic_not_uuid(self):
        buy = trade("z-buy", "buy", "2025-01-01", "1", "100")
        sell = trade("a-sell", "sell", "2025-01-01", "1", "100")
        with self.assertRaises(DomainError) as caught:
            replay([sell, buy], RATES)
        self.assertEqual(caught.exception.code, "ambiguous_order")
        sell["sequence"] = 2
        result = replay([sell, buy], RATES)
        self.assertMoney(result["positions"][0]["quantity"], "0")

    def test_decimals_and_last_partial_allocation_conserve_cost(self):
        events = [trade("b", "buy", "2025-01-01", "0.3", "100", "0.01")]
        for i in range(3):
            sell = trade(f"s{i}", "sell", "2026-01-01", "0.1", "110", "0")
            sell["sequence"] = i + 1
            events.append(sell)
        result = replay(events, RATES)
        self.assertMoney(result["positions"][0]["quantity"], "0")
        self.assertMoney(sum(Decimal(result["events"][f"s{i}"]["cost_uah"]) for i in range(3)), "1200.4")

    def test_position_transfer_preserves_origins_and_aggregate(self):
        move = event("move", "position_transfer", "2025-03-01", instrument_id="security-1",
                     quantity="1", destination_account_id="broker-b")
        result = replay([TRADES[0], move], RATES)
        self.assertMoney(sum(Decimal(p["cost_uah"]) for p in result["positions"]), "8080")
        self.assertEqual({p["account_id"] for p in result["positions"]}, {"broker-a", "broker-b"})
        moved = [lot for lot in result["lots"] if lot["account_id"] == "broker-b"][0]
        self.assertEqual(moved["buy_id"], "buy-a")
        self.assertEqual(moved["acquired_date"], "2025-01-01")

    def test_split_and_reverse_split_preserve_basis(self):
        split = event("split", "split", "2025-03-01", instrument_id="security-1", ratio="4")
        reverse = event("reverse", "reverse_split", "2025-04-01", instrument_id="security-1", ratio="0.25")
        result = replay([TRADES[0], split, reverse], RATES)
        self.assertMoney(result["positions"][0]["quantity"], "2")
        self.assertMoney(result["positions"][0]["cost_uah"], "8080")

    def test_opening_unknown_cost_never_invents_tax_basis(self):
        opening = event("opening", "opening_position", "2025-01-01", instrument_id="security-1",
                        quantity="2", acquired_date="2024-01-01", cost_known=False)
        sell = trade("s", "sell", "2026-01-01", "1", "100")
        result = replay([opening, sell], RATES)
        self.assertIsNone(result["events"]["s"]["cost_uah"])
        self.assertFalse(annual_tax(result, 2026, POLICY)["complete"])

    def test_historical_edit_invalidates_later_quantity(self):
        changed = deepcopy(TRADES)
        changed[0]["quantity"] = "0.5"
        changed[1]["quantity"] = "0.5"
        with self.assertRaises(DomainError):
            replay(changed, RATES)

    def test_unknown_types_and_nonfinite_values_are_rejected(self):
        for value in ["NaN", "Infinity", "-1", "0", "1,0", 1.1]:
            with self.subTest(value=value), self.assertRaises(DomainError):
                replay([trade("b", "buy", "2025-01-01", value, "100")], RATES)
        with self.assertRaises(DomainError):
            replay([event("x", "option", "2025-01-01")], RATES)

    def test_current_year_and_unverified_policy_cannot_be_final(self):
        result = replay(TRADES, RATES)
        self.assertFalse(annual_tax(result, 2026, POLICY, history_confirmed=True, today="2026-10-26")["complete"])
        policy = {**POLICY, "verified": False}
        tax = annual_tax(result, 2026, policy, history_confirmed=True, today="2027-01-01")
        self.assertFalse(tax["complete"])
        self.assertTrue(tax["warnings"])

    def test_transfers_do_not_create_income_or_tax(self):
        result = replay([event("d", "deposit", "2026-01-01", amount="100"),
                         event("w", "withdrawal", "2026-01-02", amount="50")], RATES)
        tax = annual_tax(result, 2026, POLICY, history_confirmed=True, today="2027-01-01")
        self.assertMoney(tax["total_due"], "0")


if __name__ == "__main__":
    unittest.main()
