"""Executable policy contracts: real evidence hashes and tax-engine compatibility."""
import hashlib
import re
import unittest
from importlib.resources import files
from pathlib import Path

from investments.policies import get_policy


class PolicyEvidenceTests(unittest.TestCase):
    def test_2026_uses_its_own_published_threshold(self):
        self.assertEqual(get_policy(2025)["exempt_sales_threshold"], "4240")
        self.assertEqual(get_policy(2026)["exempt_sales_threshold"], "4660")
        self.assertFalse(get_policy(2026)["verified"])

    def test_sources_have_actual_checksum_with_honest_representation(self):
        for source in get_policy(2025)["sources"]:
            self.assertRegex(source["sha256"], re.compile(r"^[0-9a-f]{64}$"))
            self.assertEqual(source["checksum_representation"], "curated_notes_json_not_original_bytes")
            self.assertIsNone(source["original_bytes_sha256"])
            path = Path(source["evidence_path"])
            self.assertEqual(path.parts[:2], ("admin_service", "investments"))
            evidence = files("investments").joinpath(*path.parts[2:])
            self.assertEqual(hashlib.sha256(evidence.read_bytes()).hexdigest(), source["sha256"])

    def test_policy_matches_the_projection_credit_contract(self):
        policy = get_policy(2025)
        self.assertEqual(policy["foreign_credit"], "documented_per_income")
        self.assertEqual(policy["foreign_credit_rules"]["allowed_tax"], "pit")
        self.assertFalse(policy["foreign_credit_rules"]["military_levy"])

    def test_nonresident_broker_fees_are_not_automatically_deducted(self):
        policy = get_policy(2025)
        self.assertFalse(policy["allow_direct_fees"])
        self.assertTrue(policy["fee_tax_review_required"])
        self.assertEqual(policy["fees"]["status"], "documented_costs_only")
        self.assertEqual(policy["rule_sources"]["foreign_broker_fees"], ["DPS-FOREIGN-DOCUMENTS"])
        self.assertFalse(policy["carry_loss_levy_review_required"])

    def test_explicit_equity_classification_is_not_etf_guessing(self):
        policy = get_policy(2025)
        self.assertIn("ordinary-stock", policy["supported_tax_classifications"])
        self.assertIn("ordinary-etf", policy["supported_tax_classifications"])
        self.assertIn("etf-unreviewed", policy["needs_review_classifications"])
        self.assertEqual(policy["tax_lot_method"]["status"], "accounting_choice_not_statutory")

    def test_policy_is_immutable_to_callers_and_rejects_unknown_year(self):
        policy = get_policy(2025)
        policy["sources"].clear()
        self.assertTrue(get_policy(2025)["sources"])
        with self.assertRaises(ValueError):
            get_policy(2024)
