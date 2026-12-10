"""The restore oracle must reject vacuous equality and changed accounting data."""
from copy import deepcopy
import importlib.util
from pathlib import Path
import unittest

path = Path(__file__).resolve().parents[1] / "investments_restore_acceptance.py"
spec = importlib.util.spec_from_file_location("investment_restore_runner", path)
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)


def fixture():
    return {"rates":{"2025-01-02|USD":{"value":"40"}}, "replay":{"events":{
        "buy":{"kind":"buy","rate_snapshots":[{"currency":"USD","value":"40"}]},
        "sale":{"kind":"sell","allocations":[{"buy_event_id":"buy","quantity":"2"}]}},
    }, "valuations":[{"market_value":"135"}]}


class RestoreOracleTests(unittest.TestCase):
    def test_real_fifo_used_fx_and_quote_are_required(self):
        data = fixture()
        self.assertTrue(all(runner.replay_restore_checks(data, deepcopy(data)).values()))

    def test_empty_equal_data_cannot_pass_as_restored_accounting(self):
        empty = {"rates":{}, "replay":{"events":{}}, "valuations":[]}
        result = runner.replay_restore_checks(empty, deepcopy(empty))
        self.assertFalse(result["allocations_present"])
        self.assertFalse(result["used_rates_present"])
        self.assertFalse(result["quote_present"])

    def test_changed_lot_quantity_is_detected(self):
        before = fixture()
        after = deepcopy(before)
        after["replay"]["events"]["sale"]["allocations"][0]["quantity"] = "999"
        self.assertFalse(runner.replay_restore_checks(before, after)["allocations_equal"])

    def test_changed_used_rate_is_detected_even_with_same_cached_rates(self):
        before = fixture()
        after = deepcopy(before)
        after["replay"]["events"]["buy"]["rate_snapshots"][0]["value"] = "999"
        self.assertFalse(runner.replay_restore_checks(before, after)["used_rates_equal"])

    def test_unused_cache_and_unknown_value_do_not_prove_used_historical_fx(self):
        before = fixture()
        before["replay"]["events"]["buy"]["rate_snapshots"] = [{"currency":"USD","value":None}]
        self.assertFalse(runner.replay_restore_checks(before, deepcopy(before))["used_rates_present"])
