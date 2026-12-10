"""Machine-readable exports explain FIFO without importing derived authority."""
from copy import deepcopy
import unittest

from investments.engine import replay
from investments.exchange import export_package, export_xlsx, read_package, read_xlsx
from investments.exporting import build_export_package
from investments.policies import get_policy
from investments.tax import annual_tax
from investments.tests.test_engine import RATES, TRADES, event


class ExportProjectionTests(unittest.TestCase):
    def test_position_transfer_exports_its_original_lot_allocations(self):
        events = [deepcopy(TRADES[0]), event(
            "move-a", "position_transfer", "2025-02-01", instrument_id="security-1",
            quantity="1", destination_account_id="broker-b")]
        result = replay(events, RATES)
        data = {"events": events, "rates": RATES, "replay": result, "instruments": []}
        package = build_export_package(data)
        expected = [{**allocation, "id": f"allocation:move-a:{index}",
                     "event_id": "move-a", "transfer_event_id": "move-a",
                     "buy_event_id": allocation["buy_id"], "event_kind": "position_transfer",
                     "account_id": "broker-a", "instrument_id": "security-1",
                     "trade_date": "2025-02-01", "currency": "USD"}
                    for index, allocation in enumerate(result["events"]["move-a"]["allocations"])]
        self.assertTrue(expected)
        self.assertNotIn("sell_event_id", package["allocations"][0],
                         "A lot transfer must not be exported as a sale")
        self.assertEqual(package["allocations"], expected)
        for encode, decode in ((export_package, read_package), (export_xlsx, read_xlsx)):
            with self.subTest(format=encode.__name__):
                self.assertEqual(decode(encode(package))["allocations"], expected)

    def test_sale_and_annual_sections_preserve_replay_values_without_mutating_inputs(self):
        result = replay(TRADES, RATES)
        scope = {"type": "personal", "partial": False}
        data = {"events": deepcopy(TRADES), "rates": deepcopy(RATES), "replay": result,
                "instruments": []}
        before = deepcopy(data)
        package = build_export_package(data, scope=scope)
        self.assertEqual(data, before)
        self.assertEqual(package["lots"], result["lots"])
        self.assertEqual(len(package["allocations"]), 2)
        for allocation in package["allocations"]:
            self.assertEqual(allocation["event_kind"], "sell")
            self.assertEqual(allocation["sell_event_id"], "sell-a")
            self.assertNotIn("transfer_event_id", allocation)
        self.assertEqual([row["year"] for row in package["annual_results"]], [2025, 2026])
        for row in package["annual_results"]:
            expected = annual_tax(result, row["year"], get_policy(row["year"]),
                                  history_confirmed=False, instruments=[])
            self.assertEqual({key: row[key] for key in expected}, expected)
            self.assertEqual(row["scope"], scope)
            self.assertFalse(row["filing_ready"])
            self.assertFalse(row["history_confirmed"])
        for encode, decode in ((export_package, read_package), (export_xlsx, read_xlsx)):
            with self.subTest(format=encode.__name__):
                self.assertEqual(decode(encode(package)), package)

    def test_missing_rate_does_not_turn_annual_pending_values_into_zero(self):
        data = {"events": deepcopy(TRADES), "rates": {},
                "replay": replay(TRADES, {}), "instruments": []}
        package = build_export_package(data)
        year = next(row for row in package["annual_results"] if row["year"] == 2026)
        self.assertIsNone(year["sales_result"])
        self.assertIsNone(year["total_due"])
        self.assertFalse(year["complete"])
        self.assertEqual(year["status"], "preliminary")


if __name__ == "__main__":
    unittest.main()
