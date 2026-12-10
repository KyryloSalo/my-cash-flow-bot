"""Compact read projections retain exact accounting; full audit remains the default."""
from copy import deepcopy
import unittest

from investments.engine import DomainError, annual_tax, replay
from investments.tests.test_engine import POLICY, RATES, TRADES, event, rate, trade


class CompactProjectionTests(unittest.TestCase):
    def cases(self):
        third = trade("third-fee", "buy", "2025-01-01", "1", "100")
        third["fees"] = [{"amount": "2", "currency": "EUR", "category": "broker", "capitalizable": True}]
        return [
            (TRADES, RATES, {}),
            (TRADES, {}, {}),
            ([trade("fraction-buy", "buy", "2025-01-01", "0.3", "100", "0.01"),
              trade("fraction-sale", "sell", "2026-01-01", "0.1", "110")], RATES, {}),
            ([third], {**RATES, **rate("2025-01-01", "EUR", "43")}, {}),
            ([TRADES[0], event("move", "position_transfer", "2025-03-01", instrument_id="security-1",
                               quantity="1", destination_account_id="broker-b")], RATES, {}),
            ([TRADES[0], event("split", "split", "2025-03-01", instrument_id="security-1", ratio="4"),
              event("reverse", "reverse_split", "2025-04-01", instrument_id="security-1", ratio="0.25")], RATES, {}),
            ([event("opening", "opening_position", "2025-01-01", instrument_id="security-1",
                    quantity="2", acquired_date="2024-01-01", cost_known=False),
              trade("unknown-sale", "sell", "2026-01-01", "1", "100")], RATES, {}),
            ([event("div", "dividend", "2026-01-01", instrument_id="security-1", gross="100",
                    withheld="15", withheld_currency="USD", source_country="US", fees=[])], RATES, {}),
            ([event("fund", "deposit", "2024-12-31", amount="1000"),
              event("fx", "fx", "2025-01-01", amount="40", to_currency="UAH", to_amount="1600"),
              event("move-cash", "cash_transfer", "2025-02-01", amount="10", destination_account_id="broker-b")],
             RATES, {"cash_mode": "complete"}),
        ]

    def test_exact_financial_projection_and_input_immutability(self):
        for rows, rates, options in self.cases():
            with self.subTest(events=[row["id"] for row in rows]):
                untouched = deepcopy((rows, rates))
                full = replay(rows, rates, **options)
                compact = replay(rows, rates, include_audit=False, **options)
                for key in ("engine_version", "cash_mode", "cash", "positions", "warnings"):
                    self.assertEqual(compact[key], full[key], key)
                self.assertFalse(compact["audit_included"])
                for key in ("events", "lots", "cash_movements"):
                    self.assertNotIn(key, compact)
                self.assertEqual((rows, rates), untouched)

    def test_default_audit_shape_and_order_are_unchanged(self):
        default = replay(TRADES, RATES)
        explicit = replay(TRADES, RATES, include_audit=True)
        self.assertEqual(default, explicit)
        self.assertEqual(list(default), list(explicit))
        self.assertNotIn("audit_included", default)
        self.assertIn("events", default)
        self.assertIn("lots", default)
        self.assertIn("cash_movements", default)

    def test_compact_mode_still_rejects_oversells_and_insufficient_cash(self):
        for rows, options, expected in (([TRADES[-1]], {}, "oversell"),
                                        (TRADES, {"cash_mode": "complete"}, "insufficient_cash")):
            with self.subTest(code=expected):
                with self.assertRaises(DomainError) as caught:
                    replay(rows, RATES, include_audit=False, **options)
                self.assertEqual(caught.exception.code, expected)

    def test_compact_projection_cannot_be_mistaken_for_zero_tax(self):
        compact = replay(TRADES, RATES, include_audit=False)
        with self.assertRaises(DomainError) as caught:
            annual_tax(compact, 2026, POLICY, history_confirmed=True, today="2027-01-01")
        self.assertEqual(caught.exception.code, "invalid_replay")

    def test_projection_mode_requires_an_explicit_boolean(self):
        for value in (None, "false", 0, 1):
            with self.subTest(value=value):
                with self.assertRaises(DomainError) as caught:
                    replay(TRADES, RATES, include_audit=value)
                self.assertEqual(caught.exception.code, "invalid_projection")
