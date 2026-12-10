"""Both transfer endpoints must agree across journal, funding and export views."""
import json
from unittest.mock import patch

from django.test import RequestFactory, SimpleTestCase, TestCase

from investments import services, views
from investments.models import InvestmentAccount, InvestmentEvent, InvestmentScope
from investments.paging import page_state
from investments.tests.finance_fixtures import ensure_finance_schema
from users.models import TelegramUser


class TransferEndpointPagingTests(SimpleTestCase):
    def test_all_transfer_kinds_match_each_endpoint_without_duplicates(self):
        for kind in ("cash_transfer", "position_transfer"):
            event = {
                "id": "transfer", "kind": kind, "account_id": "sender",
                "from_account_id": "unrelated-from", "to_account_id": "unrelated-to",
                "destination_account_id": "recipient",
                "trade_date": "2025-01-02",
            }
            source = {"instruments": [], "events": [event], "replay": {"events": {"transfer": {"provenance": "preserved"}}}}
            for account in ("sender", "recipient"):
                with self.subTest(kind=kind, account=account):
                    result = page_state(source, {"page": "1", "account_id": account, "kind": "transfer"})
                    self.assertEqual(result["events"], [event])
                    self.assertEqual(result["funding_events"], [event])
                    self.assertEqual(result["event_page"]["total"], 1)
                    self.assertEqual(result["replay"]["events"]["transfer"], {"provenance": "preserved"})
            for account in ("unrelated", "unrelated-from", "unrelated-to"):
                unrelated = page_state(source, {"page": "1", "account_id": account})
                self.assertEqual(unrelated["events"], [])
                self.assertEqual(unrelated["funding_events"], [])

    def test_non_transfer_and_local_fx_ignore_unrelated_payload_endpoints(self):
        for kind in ("buy", "sell", "dividend", "deposit", "withdrawal", "fx"):
            event = {
                "id": "ordinary", "kind": kind, "account_id": "actual-account",
                "destination_account_id": "unrelated", "from_account_id": "unrelated",
                "to_account_id": "unrelated", "trade_date": "2025-01-02",
            }
            source = {"accounts": [{"id": "actual-account"}, {"id": "unrelated"}], "instruments": [], "events": [event]}
            with self.subTest(kind=kind):
                result = page_state(source, {"account_id": "unrelated"})
                self.assertEqual(result["events"], [])
                self.assertEqual(result["funding_events"], [])
                self.assertEqual(views._export_events(source, {"account_ids": ["unrelated"]}), [])

    def test_same_endpoint_is_not_duplicated(self):
        event = {
            "id": "transfer", "kind": "cash_transfer", "account_id": "same",
            "destination_account_id": "same", "trade_date": "2025-01-02",
        }
        result = page_state({"instruments": [], "events": [event]}, {"account_id": "same"})
        self.assertEqual(result["events"], [event])
        self.assertEqual(result["funding_events"], [event])


class TransferEndpointDatabaseTests(TestCase):
    @classmethod
    def setUpClass(cls):
        ensure_finance_schema()
        super().setUpClass()

    def test_confirmed_cash_transfer_is_visible_to_sender_and_destination(self):
        owner = TelegramUser.objects.create(tg_user_id=795061, base_currency="UAH", lang="uk")
        scope = InvestmentScope.objects.create(owner_user_id=owner.pk)
        sender = InvestmentAccount.objects.create(
            scope=scope, owner_user_id=owner.pk, name="Transfer sender", cash_mode="complete",
            opening_cash=[{"date": "2025-01-01", "currency": "UAH", "amount": "100"}],
        )
        recipient = InvestmentAccount.objects.create(
            scope=scope, owner_user_id=owner.pk, name="Transfer recipient", cash_mode="complete",
        )
        draft = services.prepare(owner.pk, {"action": "event", "data": {
            "kind": "cash_transfer", "account_id": str(sender.pk),
            "destination_account_id": str(recipient.pk), "trade_date": "2025-01-02",
            "currency": "UAH", "amount": "1",
        }})
        services.commit(owner.pk, draft, idempotency_key="endpoint-cash-transfer")
        event = InvestmentEvent.objects.get(scope=scope)
        for account in (sender, recipient):
            with self.subTest(account=account.name), patch.object(views, "_access", return_value=owner), patch.object(views, "_family_scope", return_value=None):
                response = views.state(RequestFactory().get("/app/api/investments/state/", {
                    "page": "1", "account_id": str(account.pk), "kind": "transfer",
                }))
            self.assertEqual(response.status_code, 200)
            result = json.loads(response.content)
            self.assertEqual([row["id"] for row in result["events"]], [str(event.pk)])
            self.assertEqual([row["id"] for row in result["funding_events"]], [str(event.pk)])
        complete = services.state(owner.pk)
        for account in (sender, recipient):
            exported = views._export_events(complete, {"account_ids": [str(account.pk)]})
            self.assertEqual([row["id"] for row in exported], [str(event.pk)])
