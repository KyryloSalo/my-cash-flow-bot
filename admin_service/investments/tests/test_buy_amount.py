"""Exact gross for amount-entered buys; no database or network required."""
from decimal import Decimal
import unittest

from investments.engine import replay
from investments.money import DomainError
from investments.tests.test_engine_validation import trade, RATES


class BuyAmountTests(unittest.TestCase):
    def test_entered_gross_not_rounded_quantity_product_drives_cash_and_basis(self):
        buy = trade("b", "buy", "2025-01-01", "0.333333333333333333333333", "3", "0.01",
                    buy_amount="1.00")
        result = replay([buy], RATES)
        self.assertEqual(Decimal(result["events"]["b"]["gross"]), Decimal("1"))
        self.assertEqual(Decimal(result["cash"]["broker-a"]["USD"]), Decimal("-1.01"))
        self.assertEqual(Decimal(result["lots"][0]["principal_uah"]), Decimal("40"))
        self.assertEqual(Decimal(result["lots"][0]["cost_currency"]), Decimal("1.01"))
        self.assertEqual(buy["buy_amount"], "1.00")

    def test_rejects_mismatched_quantity_and_wrong_event_kind(self):
        for kind, quantity in [("buy", "1"), ("buy", "0.333333333333333333333334"),
                               ("deposit", "1"), ("sell", "1"), ("opening_position", "1")]:
            with self.subTest(kind=kind, quantity=quantity):
                candidate = trade("b", kind, "2025-01-01", quantity, "3", buy_amount="1")
                candidate["amount"] = "1"
                with self.assertRaises(DomainError) as caught:
                    replay([candidate], RATES)
                self.assertEqual(caught.exception.code, "invalid_buy_amount")
                self.assertEqual(caught.exception.field, "buy_amount")

    def test_buy_amount_is_strict_positive_decimal_string(self):
        for amount in [None, True, 1, 1.0, Decimal("1"), "", " 1", "+1", "1e0",
                       "NaN", "Infinity", "0", "-1", "0.0000000000000000000000001",
                       "1234567890123456789012345"]:
            with self.subTest(amount=amount), self.assertRaises(DomainError):
                replay([trade("b", "buy", "2025-01-01", "0.333333333333333333333333",
                              "3", buy_amount=amount)], RATES)

    def test_half_up_tie_and_round_up_preserve_exact_gross(self):
        for amount, price, quantity in [("1", "6", "0.166666666666666666666667"),
                                         ("0.000000000000000000000001", "2",
                                          "0.000000000000000000000001")]:
            with self.subTest(amount=amount):
                result = replay([trade("b", "buy", "2025-01-01", quantity, price,
                                       buy_amount=amount)], RATES)
                self.assertEqual(Decimal(result["events"]["b"]["gross"]), Decimal(amount))

    def test_signed_confirmation_and_json_replay_keep_entered_gross(self):
        import json
        from investments.drafts import open_draft, seal_draft

        buy = trade("b", "buy", "2025-01-01", "0.333333333333333333333333", "3",
                    "0.01", buy_amount="1.00")
        preview = replay([buy], RATES)
        draft = {"command": {"action": "event", "data": buy}, "preview": preview}
        key = "synthetic-buy-amount-test-key"
        token = seal_draft(draft, actor_id=123, key=key)
        confirmed = open_draft(token, actor_id=123, key=key)["draft"]["command"]["data"]
        stored = json.loads(json.dumps(confirmed))
        self.assertEqual(stored["buy_amount"], "1.00")
        self.assertEqual(replay([stored], RATES), preview)

    def test_complete_cash_checks_exact_amount_plus_separate_fee(self):
        from investments.tests.test_engine_validation import event

        cash = event("cash", "opening_cash", "2025-01-01", amount="1", sequence=0)
        buy = trade("b", "buy", "2025-01-01", "0.333333333333333333333333", "3",
                    buy_amount="1")
        result = replay([cash, buy], RATES, cash_mode="complete")
        self.assertEqual(Decimal(result["cash"]["broker-a"]["USD"]), Decimal("0"))
        buy["fees"][0]["amount"] = "0.01"
        with self.assertRaises(DomainError) as caught:
            replay([cash, buy], RATES, cash_mode="complete")
        self.assertEqual(caught.exception.code, "insufficient_cash")

    def test_quantity_mode_still_uses_quantity_times_price(self):
        result = replay([trade("b", "buy", "2025-01-01",
                               "0.333333333333333333333333", "3")], RATES)
        self.assertEqual(result["events"]["b"]["gross"], "0.999999999999999999999999")
