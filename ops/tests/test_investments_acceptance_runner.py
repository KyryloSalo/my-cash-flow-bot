"""The PostgreSQL runner must execute the labels that its command records."""
import importlib.util
from pathlib import Path
import unittest

path = Path(__file__).resolve().parents[1] / "investments_postgres_acceptance.py"
spec = importlib.util.spec_from_file_location("investment_pg_probe", path)
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)


class AcceptanceRunnerTests(unittest.TestCase):
    def test_default_suite_is_preserved(self):
        self.assertEqual(probe.parse_labels([]), ["investments.tests", "investments.tests_api"])

    def test_requested_target_is_not_ignored(self):
        self.assertEqual(probe.parse_labels(["--labels", "investments.tests.test_ledger_cash"]),
                         ["investments.tests.test_ledger_cash"])
