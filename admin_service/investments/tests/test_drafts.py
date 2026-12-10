"""A preview is not authority: only a bounded actor-bound server draft is."""
import unittest
from unittest.mock import patch

from investments.drafts import open_draft, seal_draft
from investments.money import DomainError


class DraftTests(unittest.TestCase):
    key = "disposable-unit-test-signing-key-not-a-credential"

    def test_signed_draft_roundtrip_rejects_another_actor_and_tampering(self):
        draft = {"command": {"action": "event", "data": {"kind": "buy", "price": "12.34"}}}
        token = seal_draft(draft, actor_id=123, key=self.key)
        opened = open_draft(token, actor_id=123, key=self.key)
        self.assertEqual(opened["draft"], draft)
        self.assertTrue(opened["idempotency_key"])
        for actor, value in [(456, token), (123, token + "broken")]:
            with self.subTest(actor=actor), self.assertRaises(DomainError):
                open_draft(value, actor_id=actor, key=self.key)

    def test_expired_draft_cannot_authorize_a_write(self):
        with patch("django.core.signing.time.time", return_value=1000):
            token = seal_draft({"action": "event"}, actor_id=123, key=self.key)
        with patch("django.core.signing.time.time", return_value=1901):
            with self.assertRaises(DomainError) as caught:
                open_draft(token, actor_id=123, key=self.key)
        self.assertEqual(caught.exception.code, "draft_expired")

    def test_large_history_preview_is_not_part_of_write_capability(self):
        draft = {
            "command": {"action": "account", "data": {"name": "Another broker"}},
            "scope_id": "00000000-0000-0000-0000-000000000041",
            "revision": 10000,
            "_scope_family_id": None,
            "_actor_created_at": "2025-01-01T00:00:00+00:00",
            "preview": {"events": [{"id": str(i), "note": str(i)} for i in range(10000)]},
        }
        token = seal_draft(draft, actor_id=123, key=self.key)
        self.assertLess(len(token), 1024)
        opened = open_draft(token, actor_id=123, key=self.key)
        self.assertEqual(opened["draft"], {k: v for k, v in draft.items() if k != "preview"})
        self.assertEqual(len(draft["preview"]["events"]), 10000)

    def test_oversized_or_wrong_type_tokens_are_rejected(self):
        for token in [None, {}, "x" * 1000000]:
            with self.subTest(token_type=type(token).__name__), self.assertRaises(DomainError):
                open_draft(token, actor_id=123, key=self.key)

    def test_only_explicit_write_authority_fields_enter_signed_draft(self):
        authority = {
            "command": {"action": "account", "data": {"name": "Broker"}},
            "scope_id": "00000000-0000-0000-0000-000000000041",
            "revision": 10,
            "_scope_family_id": 27,
            "_actor_created_at": "2025-01-01T00:00:00+00:00",
        }
        draft = {
            **authority,
            "preview": {"events": [{"note": "PRIVATE_PREVIEW"}]},
            "derived_history": [{"note": "PRIVATE_DERIVED_HISTORY"}],
            "future_display_field": "MUST_NOT_BECOME_AUTHORITY",
        }
        opened = open_draft(seal_draft(draft, actor_id=123, key=self.key),
                            actor_id=123, key=self.key)
        self.assertEqual(opened["draft"], authority)
        self.assertIn("derived_history", draft)
