import unittest
from copy import deepcopy

from investments.engine import replay
from investments.exchange import export_package, map_package, read_package
from investments.tax import annual_tax

RATES = {
    "2026-01-10|USD": {"value": "40", "requested_date": "2026-01-10", "effective_date": "2026-01-10", "source": "fixture"},
    "2026-01-11|USD": {"value": "40", "requested_date": "2026-01-11", "effective_date": "2026-01-11", "source": "fixture"},
    "2026-02-10|EUR": {"value": "45", "requested_date": "2026-02-10", "effective_date": "2026-02-10", "source": "fixture"},
    "2026-02-12|EUR": {"value": "45", "requested_date": "2026-02-12", "effective_date": "2026-02-12", "source": "fixture"},
}
POLICY = {"id": "fixture", "year": 2026, "verified": True,
          "pit_rate": "0.18", "levy_rate": "0.05", "dividend_pit_rate": "0.09",
          "allow_direct_fees": True, "carry_loss_pit": True, "carry_loss_levy": True,
          "tax_lot_scope": "account_instrument_currency", "exempt_sales_threshold": "0",
          "template_status": "verified-test", "foreign_credit": "documented_per_income"}


class DividendCorrectionTests(unittest.TestCase):
    def events(self):
        return [
            {"id": "div-1", "kind": "dividend", "account_id": "acct-old", "instrument_id": "asset-old",
             "trade_date": "2026-01-10", "currency": "USD", "gross": "100", "withheld": "15",
             "withheld_currency": "USD", "withheld_date": "2026-01-11", "source_country": "US", "fees": []},
            {"id": "corr-1", "kind": "dividend_correction", "account_id": "acct-old", "instrument_id": "asset-old",
             "trade_date": "2026-02-10", "currency": "EUR", "original_event_id": "div-1",
             "gross_delta": "-10", "withheld_delta": "-2", "withheld_currency": "EUR",
             "withheld_date": "2026-02-12", "source_country": "US", "fees": []},
        ]

    def test_correction_reverses_gross_and_withholding_on_own_currency_dates_and_tax(self):
        result = replay(self.events(), RATES)
        self.assertEqual(result["cash"]["acct-old"]["USD"], "85")
        self.assertEqual(result["cash"]["acct-old"]["EUR"], "-8")
        self.assertEqual(result["events"]["corr-1"]["original_event_id"], "div-1")
        tax = annual_tax(result, 2026, POLICY, history_confirmed=True, today="2027-01-01")
        self.assertEqual(tax["dividend_gross"], "3550")
        self.assertEqual(tax["foreign_withheld"], "510")

    def test_export_map_import_preserves_original_link_and_idempotent_input(self):
        data = {"accounts": [{"id": "acct-old"}], "instruments": [{"id": "asset-old"}],
                "events": self.events(), "rates": [{"key": k, **v} for k, v in RATES.items()]}
        restored = read_package(export_package(data))
        mapped = map_package(restored, {"acct-old": "acct-new"}, {"asset-old": "asset-new"})
        correction = next(row for row in mapped["events"] if row["id"] == "corr-1")
        self.assertEqual(correction["original_event_id"], "div-1")
        self.assertEqual(replay(mapped["events"], RATES)["cash"]["acct-new"]["EUR"], "-8")
        self.assertEqual(restored, data)


if __name__ == "__main__":
    unittest.main()
