"""Synthetic regressions for the real projection/report adapter contract."""
from hashlib import sha256
from io import BytesIO
import json
import unittest
from unittest.mock import Mock, patch
from zipfile import ZipFile

from pypdf import PdfReader
from reportlab.pdfbase.ttfonts import TTFError
from investments.reports import generate_package
from investments.report_layout import unicode_font


def fixture():
    return {
        "year": 2025, "policy_id": "ua-investments-2025-v6", "status": "preliminary",
        "total_due": "80.50", "f1_gross": "1000", "f1_cost": "700", "sales_result": "300",
        "pit": "54", "levy": "15", "dividend_gross": "100", "dividend_pit": "9",
        "dividend_levy": "5", "foreign_withheld": "2.50", "foreign_credit": "2.50",
        "dividend_pit_after_credit": "6.50", "account_ids": ["BROKER-1"],
        "sales": [{"event_id": "SALE-001", "instrument_id": "SHARE-1", "account_id": "BROKER-1",
                   "gross_uah": "1000", "acquisition_cost_uah": "700", "result_uah": "300",
                   "allocations": [{"buy_id": "BUY-001", "quantity": "2", "cost_uah": "700"}]}],
        "dividends": [{"event_id": "DIV-001", "source_country": "US", "gross_uah": "100",
                       "pit": "9", "levy": "5", "foreign_withheld": "2.50",
                       "foreign_credit": "2.50", "credit_status": "confirmed"}],
        "events": {"BUY-001": {"id": "BUY-001", "kind": "buy", "trade_date": "2025-01-03",
                               "rate_snapshot": {"rate": "40.1234", "source": "synthetic"}}},
        "warnings": [{"code": "unverified_template", "message": "Official template unavailable", "blocking": True}],
    }


class ReportRegressionTests(unittest.TestCase):
    def package(self, data=None, name="Тест платник"):
        return generate_package(data or fixture(), year=2025,
                                profile={"name": name, "tax_id": "0000000000"},
                                instruments=[{"id": "SHARE-1", "name": "Українська акція"}],
                                metadata={"generated_at": "2026-10-26T12:00:00+00:00", "synthetic": True})

    def text(self, payload, name="calculations.pdf"):
        with ZipFile(BytesIO(payload)) as archive:
            reader = PdfReader(BytesIO(archive.read(name)))
            return "\n".join(page.extract_text() or "" for page in reader.pages)

    def test_unconfirmed_2026_exports_watermarked_partial_official_template_draft(self):
        payload = generate_package(fixture(), year=2026,
                                   profile={"name": "Синтетичний Іван Тестовий", "tax_id": "0000000000"},
                                   instruments=[], metadata={"history_confirmed": False})
        with ZipFile(BytesIO(payload)) as archive:
            for name, pages in (("preliminary-main-2026.pdf", 4), ("preliminary-f1-2026.pdf", 1)):
                reader = PdfReader(BytesIO(archive.read(name)))
                self.assertEqual(len(reader.pages), pages)
                for page in reader.pages:
                    self.assertIn("PRELIMINARY", page.extract_text())
                text = "\n".join(page.extract_text() for page in reader.pages)
                self.assertIn("0000000000", text)
                self.assertIn("2026", text)
                self.assertNotIn("80.50", text)
            text = "\n".join(page.extract_text() for page in PdfReader(BytesIO(archive.read("preliminary-main-2026.pdf"))).pages)
            self.assertIn("Синтетичний Іван Тестовий", text)
            evidence = json.loads(archive.read("preliminary_form_provenance.json"))
            self.assertFalse(evidence["filing_ready"])
            self.assertFalse(evidence["year_applicability_verified"])
            self.assertIn("R001G4", evidence["financial_fields_filled"])
            self.assertIn("R0108G3", evidence["unfilled_financial_fields"])
            self.assertEqual(evidence["reporting_year"], 2026)
            self.assertNotIn("official_acceptance.json", archive.namelist())
            self.assertFalse(json.loads(archive.read("metadata.json"))["filing_ready"])

    def test_real_projection_rows_reach_pdf(self):
        text = self.text(self.package())
        for token in ("SALE-001", "BUY-001", "DIV-001", "confirmed", "40.1234", "BROKER-1"):
            self.assertIn(token, text)

    def test_real_user_path_emits_official_main_and_f1_from_metadata_confirmation(self):
        payload = generate_package(
            fixture(), year=2025,
            profile={"name": "Тест платник", "tax_id": "0000000000"},
            instruments=[{"id": "SHARE-1", "name": "Українська акція"}],
            metadata={"ordinary_classification_confirmed": True},
        )
        with ZipFile(BytesIO(payload)) as archive:
            self.assertIn("official-main-2025.pdf", archive.namelist())
            self.assertIn("official-f1-2025.pdf", archive.namelist())
            main_text = "\\n".join(page.extract_text() or "" for page in PdfReader(BytesIO(archive.read("official-main-2025.pdf"))).pages)
            f1_text = "\\n".join(page.extract_text() or "" for page in PdfReader(BytesIO(archive.read("official-f1-2025.pdf"))).pages)
            self.assertIn("Тест платник", main_text)
            self.assertIn("300.00", f1_text)

    def test_user_text_is_literal_not_pdf_markup(self):
        text = self.text(self.package(name="Платник <b>Літерал</b> & Компанія"), "main.pdf")
        self.assertIn("<b>Літерал</b>", text)
        self.assertIn("& Компанія", text)

    def test_missing_money_is_not_printed_as_zero(self):
        data = fixture()
        data["total_due"] = None
        self.assertIn("Невизначено", self.text(self.package(data), "main.pdf"))

    def test_exact_snapshot_and_checksums_are_in_package(self):
        with ZipFile(BytesIO(self.package())) as archive:
            self.assertEqual(json.loads(archive.read("snapshot.json"))["result"], fixture())
            manifest = json.loads(archive.read("metadata.json"))
            self.assertEqual(manifest["policy_snapshot"]["id"], "ua-investments-2025-v6")
            for name in ("main.pdf", "f1.pdf", "calculations.pdf", "snapshot.json"):
                self.assertEqual(manifest["files"][name]["sha256"], sha256(archive.read(name)).hexdigest())

    def test_same_frozen_input_produces_same_bytes(self):
        self.assertEqual(self.package(), self.package())

    def test_linux_font_is_tried_after_missing_windows_fonts(self):
        with patch("investments.report_layout.pdfmetrics.getRegisteredFontNames", return_value=[]), \
             patch("investments.report_layout.pdfmetrics.registerFont"), \
             patch("investments.report_layout.TTFont", side_effect=[TTFError("absent"), TTFError("absent"), Mock()]) as font:
            self.assertEqual(unicode_font(), "InvestmentUnicode")
            self.assertIn("DejaVuSans.ttf", font.call_args.args[1])

    def test_one_oversized_literal_cell_splits_across_pages(self):
        data = fixture()
        data["events"]["BUY-001"]["raw_note"] = "X" * 40000 + "END-LONG-NOTE"
        self.assertIn("END-LONG-NOTE", self.text(self.package(data)))

    def test_hundreds_of_sales_retain_last_row_and_literal_long_names(self):
        data = fixture()
        data["sales"] = [{**data["sales"][0], "event_id": f"SALE-{index:04d}"} for index in range(220)]
        text = self.text(self.package(data, name="Довге ім'я та українські літери " * 35))
        self.assertIn("SALE-0000", text)
        self.assertIn("SALE-0219", text)
