"""Account-local cash completeness must never become a portfolio-wide bypass."""
from copy import deepcopy
from decimal import Decimal
import unittest

from investments.engine import replay
from investments.money import DomainError


def movement(identifier, account, kind, amount, day="2025-01-01", **extra):
    return {"id": identifier, "account_id": account, "kind": kind,
            "amount": amount, "currency": "UAH", "trade_date": day, **extra}


class PerAccountCashTests(unittest.TestCase):
    def test_partial_deficit_is_local_and_input_is_immutable(self):
        rows = [movement("a-open", "A", "opening_cash", "100"),
                movement("b-open", "B", "opening_cash", "100"),
                movement("b-out", "B", "withdrawal", "110")]
        modes = {"A": "complete", "B": "partial"}
        before = deepcopy((rows, modes))
        result = replay(rows, {}, cash_modes=modes)
        self.assertEqual(Decimal(result["cash"]["B"]["UAH"]), Decimal("-10"))
        self.assertEqual(result["cash_mode"], "mixed")
        self.assertEqual(result["cash_modes"], modes)
        warning = next(row for row in result["warnings"] if row["code"] == "partial_cash_history")
        self.assertEqual(warning["account_id"], "B")
        self.assertFalse(warning["affects_tax"])
        self.assertEqual((rows, modes), before)

    def test_complete_same_day_order_remains_required(self):
        rows = [movement("a-open", "A", "opening_cash", "100"),
                movement("a-out", "A", "withdrawal", "10"),
                movement("b-open", "B", "opening_cash", "100")]
        with self.assertRaises(DomainError) as raised:
            replay(rows, {}, cash_modes={"A": "complete", "B": "partial"})
        self.assertEqual(raised.exception.code, "ambiguous_order")

    def test_unmapped_account_is_not_silently_partial(self):
        with self.assertRaises(DomainError) as raised:
            replay([movement("open", "A", "opening_cash", "100")], {}, cash_modes={})
        self.assertEqual(raised.exception.code, "unknown_cash_account")

    def test_invalid_mapping_is_a_domain_error(self):
        for modes in ([], {"A": []}, {"A": "incomplete"}, {True: "complete"}):
            with self.subTest(modes=modes), self.assertRaises(DomainError) as raised:
                replay([], {}, cash_modes=modes)
            self.assertEqual(raised.exception.code, "invalid_cash_mode")

    def test_legacy_global_mode_stays_compatible(self):
        result = replay([movement("open", "A", "opening_cash", "100")], {}, cash_mode="complete")
        self.assertEqual(result["cash_mode"], "complete")
        self.assertNotIn("cash_modes", result)
