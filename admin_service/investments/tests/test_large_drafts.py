"""Synthetic volume boundary for the required 1,500-operation workflow."""
import unittest
from investments.drafts import MAX_TOKEN_BYTES, open_draft, seal_draft


class LargeDraftTests(unittest.TestCase):
    def test_1500_row_import_can_use_one_actor_bound_confirmation(self):
        draft = {"command": {"action": "import", "data": {"package": {"events": [
            {"id": f"synthetic-{i}", "sequence": i, "kind": "buy", "quantity": "0.125", "price": "100.0001",
             "raw_source": {"row": "SYNTHETIC BROKER ACCEPTANCE DATA; " * 30}}
            for i in range(1500)
        ]}}}}
        token = seal_draft(draft, actor_id=77, key="synthetic-unit-signing-key")
        self.assertLess(len(token), MAX_TOKEN_BYTES)
        self.assertEqual(open_draft(token, actor_id=77, key="synthetic-unit-signing-key")["draft"], draft)
