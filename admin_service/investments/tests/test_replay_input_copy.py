import unittest
from copy import deepcopy
from unittest.mock import patch
from investments.engine import _ordered_events, replay
from investments.tests.test_engine import RATES, TRADES

class InputCopyTests(unittest.TestCase):
    def test_ordering_only_copies_row_containers(self):
        with patch('investments.engine.deepcopy', wraps=deepcopy) as spy:
            rows = _ordered_events(TRADES)
        self.assertEqual(spy.call_count, 0)
        self.assertIsNot(rows[0], TRADES[0])

    def test_public_result_does_not_alias_input_metadata(self):
        rows = deepcopy(TRADES)
        rows[0]['raw_source'] = {'nested': []}
        expected = deepcopy(rows)
        full = replay(rows, RATES)
        full['events'][rows[0]['id']]['raw_source']['nested'].append('local')
        self.assertEqual(rows, expected)
