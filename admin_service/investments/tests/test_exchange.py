"""Canonical files are lossless inputs, never authority to another user's account."""
from copy import deepcopy
import unittest

from investments.exchange import export_package, read_package, map_package, export_xlsx, read_flat_csv
from investments.money import DomainError
from io import BytesIO
from openpyxl import load_workbook
from investments.engine import replay
from investments.tests.test_engine import RATES, TRADES


class PackageTests(unittest.TestCase):
    def test_package_roundtrips_exact_inputs_and_accounting(self):
        original = {
            "accounts": [{"id": "broker-a", "name": "=HYPERLINK(\"bad\")", "currency": "USD"}],
            "instruments": [{"id": "security-1", "ticker": "ETF", "name": "Український портфель"}],
            "events": deepcopy(TRADES),
            "rates": [{"key": key, **value} for key, value in RATES.items()],
            "prices": [],
            "lots": replay(TRADES, RATES)["lots"],
            "annual_results": [{"year": 2026, "total_due": "1496.38", "status": "preliminary"}],
        }
        before = deepcopy(original)
        restored = read_package(export_package(original))
        self.assertEqual(restored, original)
        self.assertEqual(original, before)
        rates = {row["key"]: {key: value for key, value in row.items() if key != "key"}
                 for row in restored["rates"]}
        self.assertEqual(replay(restored["events"], rates), replay(TRADES, RATES))

    def test_mapping_is_explicit_and_drops_file_authority_and_derived_outputs(self):
        original = {"accounts": [{"id": "broker-a", "owner_user_id": 999}],
                    "instruments": [{"id": "security-1"}], "events": deepcopy(TRADES), "lots": [{"fake": True}]}
        with self.assertRaises(DomainError):
            map_package(original, {}, {})
        mapped = map_package(original, {"broker-a": "owned-broker"}, {"security-1": "owned-asset"})
        self.assertEqual(mapped["events"][0]["account_id"], "owned-broker")
        self.assertEqual(mapped["events"][0]["instrument_id"], "owned-asset")
        self.assertNotIn("lots", mapped)
        self.assertNotIn("owner_user_id", mapped["accounts"][0])
        self.assertEqual(original["events"][0]["account_id"], "broker-a")

    def test_xlsx_never_evaluates_untrusted_text_or_changes_exact_decimal_payload(self):
        raw = {"events": [{"id": "e", "note": "=HYPERLINK(\"evil\")", "quantity": "0.1234567890123456789"}]}
        workbook = load_workbook(BytesIO(export_xlsx(raw)), data_only=False)
        sheet = workbook["events"]
        self.assertFalse(any(cell.data_type == "f" for row in sheet for cell in row))
        self.assertIn("0.1234567890123456789", str(sheet.cell(2, len(sheet[1])).value))

    def test_flat_csv_requires_explicit_decimal_and_iso_dates(self):
        content = 'id;kind;account_id;instrument_id;trade_date;quantity;price;currency\ne;buy;a;i;2025-01-01;1,5;100,25;USD\n'.encode("utf-8-sig")
        rows = read_flat_csv(content, delimiter=";", decimal_separator=",")
        self.assertEqual(rows["events"][0]["quantity"], "1.5")
        self.assertEqual(rows["events"][0]["price"], "100.25")
        with self.assertRaises(DomainError):
            read_flat_csv(content.replace(b"2025-01-01", b"03/04/2025"), delimiter=";", decimal_separator=",")


if __name__ == "__main__":
    unittest.main()
