"""The retained DPS PDF/XSD row identities, not project-table labels, bind values."""
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from investments.documents import map_filled_values, official_asset_manifest
import investments.documents as documents


class SourceBoundMappingTests(unittest.TestCase):
    profile = {"year": 2025, "name": "Синтетичний платник", "tax_id": "0000000000"}

    def project(self, **extra):
        return {"f1_gross": "1000.00", "f1_cost": "700.00", "sales_result": "300.00",
                "carry_loss_input": "0", "taxable_base": "300.00", "levy_base": "300.00",
                "pit": "54.00", "levy": "15.00", **extra}

    def test_f1_gross_cost_and_result_are_different_source_columns(self):
        fields = map_filled_values(self.project(), self.profile)
        self.assertEqual(fields.get("R001G4"), "1000.00")
        self.assertEqual(fields.get("R001G5"), "700.00")
        self.assertEqual(fields.get("R001G6"), "300.00")
        self.assertEqual(fields.get("R003G6"), "300.00")
        self.assertEqual(fields.get("R031G6"), "300.00")
        self.assertEqual(fields.get("R032G6"), "0.00")

    def test_main_pit_and_levy_are_not_written_into_income_fields(self):
        fields = map_filled_values(self.project(), self.profile)
        self.assertEqual(fields.get("R0108G3"), "300.00")
        self.assertEqual(fields.get("R0108G6"), "54.00")
        self.assertEqual(fields.get("R0108G7"), "15.00")
        self.assertEqual(fields.get("R004G6"), "54.00")
        self.assertEqual(fields.get("R042G6"), "54.00")
        self.assertEqual(fields.get("R005G6"), "15.00")
        self.assertEqual(fields.get("R052G6"), "15.00")
        self.assertNotIn("R0110G3", fields)
        self.assertNotIn("R0111G3", fields)
        self.assertNotIn("R012G3", fields)

    def test_carry_loss_changes_row_three_not_current_year_gross_or_cost(self):
        fields = map_filled_values(self.project(carry_loss_input="50.00", taxable_base="250.00",
                                                levy_base="250.00", pit="45.00", levy="12.50"), self.profile)
        self.assertEqual(fields.get("R001G6"), "300.00")
        self.assertEqual(fields.get("R002G6"), "50.00")
        self.assertEqual(fields.get("R003G6"), "250.00")
        self.assertEqual(fields.get("R031G6"), "250.00")
        self.assertEqual(fields.get("R0108G3"), "250.00")

    def test_negative_result_has_signed_row_three_and_unsigned_row_three_two(self):
        fields = map_filled_values(self.project(f1_cost="1300.00", sales_result="-300.00",
                                                carry_loss_input="50.00", taxable_base="0", levy_base="0",
                                                pit="0", levy="0"), self.profile)
        self.assertEqual(fields.get("R001G6"), "-300.00")
        self.assertEqual(fields.get("R003G6"), "-350.00")
        self.assertEqual(fields.get("R031G6"), "0.00")
        self.assertEqual(fields.get("R032G6"), "350.00")
        self.assertEqual(fields.get("R0108G3"), "0.00")

    def test_incomplete_money_is_not_replaced_by_zero(self):
        fields = map_filled_values({"f1_gross": None, "sales_result": None, "pit": None}, self.profile)
        for field in ("R001G4", "R001G6", "R003G6", "R031G6", "R0108G3", "R0108G6"):
            self.assertNotIn(field, fields)

    def test_an_unrepresentable_policy_base_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "form_policy_mismatch"):
            map_filled_values(self.project(taxable_base="250.00"), self.profile)

    def test_corrupt_pdf_or_xsd_is_not_reported_as_verified(self):
        source = Path(documents.__file__).parent / "assets" / "official-forms-2025"
        for name in ("F0100215.pdf", "F0121215.xsd"):
            with self.subTest(name=name), TemporaryDirectory() as directory:
                target = Path(directory) / "assets"
                shutil.copytree(source, target)
                path = target / name
                path.write_bytes(path.read_bytes() + b"\nTAMPERED\n")
                with self.assertRaisesRegex(ValueError, "official_asset_checksum_mismatch"):
                    official_asset_manifest(target)

    def test_verified_binary_never_means_a_filing_ready_form(self):
        result = official_asset_manifest()
        self.assertEqual(len(result["members"]), 4)
        self.assertTrue(all(row.get("verified_checksum") for row in result["members"]))
        self.assertFalse(result.get("year_applicability_verified", True))
        self.assertFalse(result.get("filing_ready", True))

    def test_report_generation_checks_source_integrity_not_only_the_standalone_helper(self):
        with patch("investments.documents.official_asset_manifest", side_effect=ValueError("official_asset_checksum_mismatch")):
            with self.assertRaisesRegex(ValueError, "official_asset_checksum_mismatch"):
                documents.build_documents(self.project(), self.profile)
