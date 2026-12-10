"""Synthetic fixtures for policy-sensitive projection boundaries."""
from copy import deepcopy
from decimal import Decimal
import unittest
from investments.policies import get_policy
from investments.tax import annual_tax


class ProjectionPolicyTests(unittest.TestCase):
    def setUp(self):
        self.policy = get_policy(2025)
        self.policy["template_status"] = "verified-test"
        self.result = {"events": {"sale": {
            "id": "sale", "kind": "sell", "trade_date": "2025-06-01", "account_id": "account", "instrument_id": "equity",
            "gross_uah": "10000", "principal_cost_uah": "5000", "cost_uah": "5000", "direct_fee_uah": "0",
            "buy_fee_cost_uah": "0", "fees": [], "allocations": []}}, "warnings": []}
        self.kwargs = {"history_confirmed": True, "today": "2026-10-26"}

    def test_unknown_etf_classification_never_gets_an_ordinary_tax_total(self):
        original = deepcopy(self.result)
        projected = annual_tax(self.result, 2025, self.policy, instruments=[{"id": "equity", "asset_type": "etf", "tax_classification": "etf-unreviewed"}], **self.kwargs)
        self.assertIsNone(projected["total_due"])
        self.assertIn("instrument_tax_classification_needs_review", [w["code"] for w in projected["warnings"]])
        self.assertEqual(self.result, original)

    def test_explicit_ordinary_stock_is_supported_without_blanket_review(self):
        projected = annual_tax(self.result, 2025, self.policy, instruments=[{"id": "equity", "asset_type": "stock", "tax_classification": "ordinary-stock"}], **self.kwargs)
        self.assertEqual(Decimal(projected["total_due"]), Decimal("5000") * (Decimal("0.18") + Decimal("0.05")))
        self.assertTrue(projected["complete"])

    def test_explicit_ordinary_etf_is_supported_without_guessing_its_domicile(self):
        projected = annual_tax(self.result, 2025, self.policy, instruments=[{"id": "equity", "asset_type": "etf", "tax_classification": "ordinary_etf"}], **self.kwargs)
        self.assertEqual(Decimal(projected["total_due"]), Decimal("5000") * (Decimal("0.18") + Decimal("0.05")))
        self.assertTrue(projected["complete"])

    def test_disputed_fee_deduction_is_visible_and_not_automatically_applied(self):
        self.result["events"]["sale"].update(cost_uah="5050", buy_fee_cost_uah="50")
        projected = annual_tax(self.result, 2025, self.policy, **self.kwargs)
        self.assertEqual(projected["f1_cost"], "5000")
        self.assertIn("fee_excluded_from_tax_cost", [w["code"] for w in projected["warnings"]])
        self.assertTrue(projected["complete"])

    def test_documented_prior_loss_is_applied_to_pit_but_not_current_levy_base(self):
        projected = annual_tax(self.result, 2025, self.policy, carry_loss="1000", carry_loss_confirmed=True, **self.kwargs)
        self.assertNotIn("carry_loss_levy_needs_review", [w["code"] for w in projected["warnings"]])
        self.assertTrue(projected["complete"])
        self.assertEqual(Decimal(projected["pit"]), Decimal("720"))
        self.assertEqual(Decimal(projected["levy"]), Decimal("250"))

    def test_documented_foreign_credit_uses_the_same_policy_contract_as_the_kernel(self):
        result = {"events": {"div": {"id": "div", "kind": "dividend", "trade_date": "2025-01-01", "account_id": "account", "instrument_id": "equity",
                  "gross_uah": "1000", "withheld_uah": "150", "credit_status": "confirmed", "credit_limit_uah": "90", "credit_document_id": "synthetic-reviewed-proof", "source_country": "US", "credit_country_eligible": True}}, "warnings": []}
        projected = annual_tax(result, 2025, self.policy, **self.kwargs)
        self.assertEqual(Decimal(projected["foreign_credit"]), Decimal("90"))
        self.assertEqual(Decimal(projected["dividend_levy"]), Decimal("50"))
        self.assertEqual(Decimal(projected["total_due"]), Decimal("50"))
