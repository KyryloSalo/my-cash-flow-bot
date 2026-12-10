"""Behavioral regressions discovered while verifying the new pure kernel."""
from decimal import Decimal
import unittest

from investments.engine import DomainError, annual_tax, replay
from investments.tests.test_engine import POLICY, RATES, event, trade


class EngineRegressionTests(unittest.TestCase):
    def test_later_paid_fee_does_not_reuse_trade_day_sequence(self):
        funding = event("fund-usd", "deposit", "2024-12-31", amount="100")
        buy = trade("buy", "buy", "2025-01-01", "1", "10")
        buy["sequence"] = 2
        buy["fees"] = [{"amount": "10", "currency": "EUR", "category": "broker",
                        "capitalizable": True, "paid_date": "2025-02-01"}]
        eur_funding = event("fund-eur", "deposit", "2025-02-01", amount="10", currency="EUR")
        with self.assertRaises(DomainError) as caught:
            replay([funding, buy, eur_funding], RATES, cash_mode="complete")
        self.assertEqual(caught.exception.code, "ambiguous_order")
        buy["fees"][0]["sequence"] = 2
        result = replay([funding, buy, eur_funding], RATES, cash_mode="complete")
        self.assertEqual(Decimal(result["cash"]["broker-a"]["EUR"]), Decimal("0"))

    def test_explicit_zero_opening_cash_is_known_not_absent(self):
        opening = event("opening", "opening_cash", "2025-01-01", amount="0")
        result = replay([opening], RATES, cash_mode="complete")
        self.assertEqual(result["cash"], {"broker-a": {"USD": "0"}})

    def test_future_corporate_action_cannot_change_earlier_year(self):
        future = event("future", "unsupported_corporate_action", "2027-02-01", action_type="merger")
        before = annual_tax(replay([], RATES), 2026, POLICY,
                            history_confirmed=True, today="2027-01-01")
        after = annual_tax(replay([future], RATES), 2026, POLICY,
                           history_confirmed=True, today="2027-01-01")
        self.assertTrue(before["complete"])
        self.assertEqual(after, before)


if __name__ == "__main__":
    unittest.main()
