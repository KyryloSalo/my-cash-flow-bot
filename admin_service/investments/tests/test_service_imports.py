from django.test import TestCase
from investments.services import commit, prepare, state


class ImportRegressionTests(TestCase):
    def test_exported_manual_event_reimports_without_a_second_trade(self):
        user = 510
        commit(user, {"action": "account", "data": {"name": "Synthetic", "cash_mode": "incomplete"}}, key="a", expected_revision=0)
        account = state(user)["accounts"][0]["id"]
        commit(user, {"action": "instrument", "data": {"name": "Synthetic", "asset_type": "stock"}}, key="i", expected_revision=1)
        instrument = state(user)["instruments"][0]["id"]
        event = {"kind": "buy", "account_id": account, "instrument_id": instrument, "trade_date": "2025-01-02", "sequence": 0, "quantity": "1", "price": "100", "currency": "UAH", "fees": []}
        commit(user, {"action": "event", "data": event}, key="e", expected_revision=2)
        before = state(user)
        draft = prepare(user, {"action": "import", "data": {"package": {"events": before["events"]}}})
        commit(user, draft, key="import")
        after = state(user)
        self.assertEqual(after["events"], before["events"])
        self.assertEqual(after["replay"], before["replay"])
