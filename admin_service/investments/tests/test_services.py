from django.test import TestCase
from decimal import Decimal
from django.db import connection
from django.utils import timezone
from investments.models import IdempotencyReceipt, InvestmentEvent, InvestmentScope
from investments.services import commit, prepare, state
from investments.money import DomainError
from investments.tests.finance_fixtures import ensure_finance_schema


class InvestmentServiceTests(TestCase):
    @classmethod
    def setUpClass(cls):
        ensure_finance_schema()
        super().setUpClass()

    def family(self, family_id, owner_id, member_id=None):
        from users.models import TelegramUser
        for user_id in [owner_id] + ([member_id] if member_id else []):
            TelegramUser.objects.get_or_create(tg_user_id=user_id)
        now = timezone.now()
        with connection.cursor() as cursor:
            cursor.execute("INSERT INTO families (id,name,owner_user_id,status,created_at,updated_at) VALUES (%s,%s,%s,'active',%s,%s)", [family_id, "Synthetic family", owner_id, now, now])
            for user, role in [(owner_id, "owner")] + ([(member_id, "member")] if member_id else []):
                cursor.execute("INSERT INTO family_members (family_id,user_id,role,status,joined_at,created_at,updated_at) VALUES (%s,%s,%s,'active',%s,%s,%s)", [family_id, user, role, now, now, now])

    def test_idempotent_account_commit_and_revision(self):
        command = {"action": "account", "data": {"name": "Broker", "cash_mode": "incomplete"}}
        first = commit(101, command, key="k1", expected_revision=0)
        second = commit(101, command, key="k1", expected_revision=99)
        self.assertEqual(first, second)
        self.assertEqual(state(101)["revision"], 1)

    def test_reused_key_with_different_payload_rejected(self):
        commit(102, {"action": "account", "data": {"name": "A"}}, key="k", expected_revision=0)
        with self.assertRaises(DomainError) as ctx:
            commit(102, {"action": "account", "data": {"name": "B"}}, key="k", expected_revision=1)
        self.assertEqual(ctx.exception.code, "idempotency_conflict")

    def test_family_scope_is_shared_but_owner_is_retained(self):
        self.family(77, 201, 202)
        command = {"action": "account", "data": {"name": "Family broker", "cash_mode": "incomplete"}}
        commit(201, {**command, "data": {**command["data"], "family_id": 77}}, key="a", expected_revision=0, family_id=77)
        visible = state(202, family_id=77)
        self.assertEqual(visible["accounts"][0]["owner_user_id"], 201)

    def test_family_scope_rejects_nonmember(self):
        self.family(88, 211)
        command = {"action": "account", "data": {"name": "Family broker", "cash_mode": "incomplete"}}
        commit(211, command, key="a", expected_revision=0, family_id=88)
        with self.assertRaises(DomainError) as ctx:
            state(212, family_id=88)
        self.assertEqual(ctx.exception.code, "forbidden")

    def test_member_cannot_update_another_owners_family_event(self):
        from accounts.models import Account
        self.family(93, 801, 802)
        wallet = Account.objects.create(tg_user_id=801, family_id=93, label="Family wallet", currency="UAH", balance="500")
        commit(801, {"action":"account","data":{"name":"Alice broker","cash_mode":"complete","linked_account_id":wallet.pk}}, key="owner-account", expected_revision=0, family_id=93)
        account = state(801, family_id=93)["accounts"][0]["id"]
        funding = {"action":"event","data":{"account_id":account,"kind":"deposit","trade_date":"2025-01-01","amount":"100","source_amount":"100","currency":"UAH"}}
        commit(801, prepare(801, funding, family_id=93), key="owner-funding", family_id=93)
        event = InvestmentEvent.objects.get(scope__family_id=93)
        before = state(801, family_id=93)
        receipt_count = IdempotencyReceipt.objects.filter(scope=event.scope).count()
        command = {"action":"event","event_id":str(event.pk),"expected_event_revision":event.revision,"data":{**event.payload,"amount":"101","source_amount":"101","owner_user_id":802}}
        with self.assertRaises(DomainError) as rejected:
            commit(802, command, key="unauthorized-edit", expected_revision=before["revision"], family_id=93)
        self.assertEqual(rejected.exception.code, "forbidden")
        after = state(801, family_id=93)
        wallet.refresh_from_db()
        event.refresh_from_db()
        self.assertEqual(after["revision"], before["revision"])
        self.assertEqual(after["events"], before["events"])
        self.assertEqual(after["cash"], before["cash"])
        self.assertEqual(event.revision, 1)
        self.assertEqual(wallet.balance, Decimal("400"))
        self.assertEqual(IdempotencyReceipt.objects.filter(scope=event.scope).count(), receipt_count)

    def test_family_owner_can_manage_another_members_event_without_taking_tax_ownership(self):
        from accounts.models import Account
        self.family(94, 901, 902)
        wallet = Account.objects.create(tg_user_id=902, family_id=94, label="Shared wallet", currency="UAH", balance="500")
        commit(902, {"action":"account","data":{"name":"Bob broker","cash_mode":"complete","linked_account_id":wallet.pk}}, key="bob-account", expected_revision=0, family_id=94)
        account = state(902, family_id=94)["accounts"][0]["id"]
        command = {"action":"event","data":{"account_id":account,"kind":"deposit","trade_date":"2025-01-01","amount":"100","source_amount":"100","currency":"UAH"}}
        commit(902, prepare(902, command, family_id=94), key="bob-funding", family_id=94)
        event = InvestmentEvent.objects.get(scope__family_id=94)
        update = {"action":"event","event_id":str(event.pk),"expected_event_revision":event.revision,"data":{**event.payload,"amount":"101","source_amount":"101","owner_user_id":901}}
        commit(901, prepare(901, update, family_id=94), key="admin-edit", family_id=94)
        event.refresh_from_db(); wallet.refresh_from_db()
        self.assertEqual(event.owner_user_id, 902)
        self.assertEqual(event.revision, 2)
        self.assertEqual(wallet.balance, Decimal("399"))

    def test_revision_conflict_does_not_write(self):
        commit(301, {"action": "account", "data": {"name": "A"}}, key="a", expected_revision=0)
        with self.assertRaises(DomainError):
            commit(301, {"action": "account", "data": {"name": "B"}}, key="b", expected_revision=0)
        self.assertEqual(state(301)["revision"], 1)

    def test_member_cannot_archive_another_owners_family_broker(self):
        from investments.models import InvestmentAccount
        self.family(95, 1001, 1002)
        commit(1001, {"action":"account","data":{"name":"Alice broker"}}, key="alice-broker", expected_revision=0, family_id=95)
        account = InvestmentAccount.objects.get(scope__family_id=95)
        before = state(1001, family_id=95)
        receipts = IdempotencyReceipt.objects.filter(scope=account.scope).count()
        with self.assertRaises(DomainError) as denied:
            commit(1002, {"action":"archive","data":{"account_id":str(account.pk),"owner_user_id":1002}}, key="forbidden-archive", expected_revision=before["revision"], family_id=95)
        self.assertEqual(denied.exception.code, "forbidden")
        account.refresh_from_db()
        self.assertIsNone(account.archived_at)
        self.assertEqual(state(1001, family_id=95)["revision"], before["revision"])
        self.assertEqual(IdempotencyReceipt.objects.filter(scope=account.scope).count(), receipts)

    def test_fabricated_family_never_creates_a_scope(self):
        with self.assertRaises(DomainError):
            state(401, family_id=999)
        self.assertFalse(InvestmentScope.objects.filter(family_id=999).exists())

    def family_funding_fixture(self):
        from accounts.models import Account
        self.family(96, 1101, 1102)
        wallet = Account.objects.create(tg_user_id=1101, family_id=96, label="Family source", currency="UAH", balance="500")
        commit(1101, {"action":"account","data":{"name":"Owned broker","cash_mode":"complete","linked_account_id":wallet.pk}}, key="fixture-account", expected_revision=0, family_id=96)
        account = state(1101, family_id=96)["accounts"][0]["id"]
        command = {"action":"event","data":{"account_id":account,"kind":"deposit","trade_date":"2025-01-01","amount":"100","source_amount":"100","currency":"UAH"}}
        commit(1101, prepare(1101, command, family_id=96), key="fixture-funding", family_id=96)
        return wallet, InvestmentEvent.objects.get(scope__family_id=96)

    def test_member_cannot_delete_another_owners_event_or_get_a_receipt(self):
        wallet, event = self.family_funding_fixture()
        before = state(1101, family_id=96)
        receipts = IdempotencyReceipt.objects.filter(scope=event.scope).count()
        command = {"action":"event_delete","event_id":str(event.pk),"expected_event_revision":event.revision,"data":dict(event.payload)}
        with self.assertRaises(DomainError) as denied:
            commit(1102, command, key="forbidden-delete", expected_revision=before["revision"], family_id=96)
        self.assertEqual(denied.exception.code, "forbidden")
        event.refresh_from_db(); wallet.refresh_from_db()
        self.assertIsNone(event.deleted_at)
        self.assertEqual(wallet.balance, Decimal("400"))
        self.assertEqual(state(1101, family_id=96), before)
        self.assertEqual(IdempotencyReceipt.objects.filter(scope=event.scope).count(), receipts)

    def test_member_cannot_relink_another_owners_broker_even_to_visible_source(self):
        from accounts.models import Account
        wallet, event = self.family_funding_fixture()
        other = Account.objects.create(tg_user_id=1102, family_id=96, label="Member source", currency="UAH", balance="500")
        before = state(1101, family_id=96)
        command = {"action":"legacy_link","data":{"account_id":str(event.account_id),"linked_account_id":other.pk,"owner_user_id":1102}}
        with self.assertRaises(DomainError) as denied:
            prepare(1102, command, family_id=96)
        self.assertEqual(denied.exception.code, "forbidden")
        with self.assertRaises(DomainError):
            commit(1102, command, key="forbidden-relink", expected_revision=before["revision"], family_id=96)
        event.account.refresh_from_db(); wallet.refresh_from_db(); other.refresh_from_db()
        self.assertEqual(event.account.linked_account_id, wallet.pk)
        self.assertEqual((wallet.balance, other.balance), (Decimal("400"), Decimal("500")))
        self.assertEqual(state(1101, family_id=96), before)

    def test_event_edit_cannot_reassign_its_physical_owner_via_account(self):
        wallet, event = self.family_funding_fixture()
        commit(1102, prepare(1102, {"action":"account","data":{"name":"Bob broker","cash_mode":"complete"}}, family_id=96), key="bob-target", family_id=96)
        before = state(1101, family_id=96)
        target = next(a["id"] for a in before["accounts"] if a["owner_user_id"] == 1102)
        command = {"action":"event","event_id":str(event.pk),"expected_event_revision":event.revision,"data":{**event.payload,"account_id":target,"owner_user_id":1102}}
        receipts = IdempotencyReceipt.objects.filter(scope=event.scope).count()
        with self.assertRaises(DomainError) as denied:
            commit(1101, command, key="reassign-owner", expected_revision=before["revision"], family_id=96)
        self.assertEqual(denied.exception.code, "invalid_owner_change")
        self.assertEqual(state(1101, family_id=96), before)
        wallet.refresh_from_db(); event.refresh_from_db()
        self.assertEqual(wallet.balance, Decimal("400"))
        self.assertEqual(event.owner_user_id, 1101)
        self.assertEqual(IdempotencyReceipt.objects.filter(scope=event.scope).count(), receipts)

    def test_removed_owner_loses_existing_family_scope(self):
        self.family(91, 411)
        commit(411, {"action": "account", "data": {"name": "Family broker"}}, key="a", expected_revision=0, family_id=91)
        with connection.cursor() as cursor:
            cursor.execute("UPDATE family_members SET removed_at=%s WHERE family_id=91 AND user_id=411", [timezone.now()])
        with self.assertRaises(DomainError):
            state(411, family_id=91)

    def test_family_event_owner_is_the_broker_owner_not_recording_member(self):
        self.family(92, 421, 422)
        commit(421, {"action": "account", "data": {"name": "Family broker"}}, key="a", expected_revision=0, family_id=92)
        aid = state(422, family_id=92)["accounts"][0]["id"]
        command = {"action": "event", "data": {"account_id": aid, "kind": "deposit", "amount": "100", "currency": "UAH", "trade_date": "2025-01-01", "sequence": 0, "owner_user_id": 999}}
        draft = prepare(422, command, family_id=92)
        commit(422, draft, key="event", family_id=92)
        self.assertEqual(state(422, family_id=92)["events"][0]["owner_user_id"], 421)

    def test_private_primary_source_of_another_user_is_rejected_in_preview(self):
        from accounts.models import Account
        from users.models import TelegramUser
        other = TelegramUser.objects.create(tg_user_id=431)
        source = Account.objects.create(tg_user=other, label="Private source", currency="UAH", balance="500")
        with self.assertRaises(DomainError):
            prepare(432, {"action": "account", "data": {"name": "Broker", "linked_account_id": source.pk}})
        source.refresh_from_db()
        self.assertEqual(str(source.balance), "500.00")

    def test_manual_quote_values_decimal_wire_quantity(self):
        actor = 7061
        def add(command, key):
            return commit(actor, prepare(actor, command), idempotency_key=key)
        add({"action":"account","data":{"name":"Valuation broker","cash_mode":"complete"}}, "valuation-account")
        account = state(actor)["accounts"][0]["id"]
        add({"action":"event","data":{"account_id":account,"kind":"deposit","trade_date":"2025-01-01","sequence":0,"amount":"100","currency":"UAH"}}, "valuation-funding")
        add({"action":"instrument","data":{"name":"Synthetic share","asset_type":"stock"}}, "valuation-instrument")
        instrument = state(actor)["instruments"][0]["id"]
        add({"action":"event","data":{"account_id":account,"instrument_id":instrument,"kind":"buy","trade_date":"2025-01-02","quantity":"2.5","price":"10","currency":"UAH"}}, "valuation-buy")
        add({"action":"price","data":{"instrument_id":instrument,"currency":"UAH","price":"11","date":"2025-01-03"}}, "valuation-price")
        valuation = state(actor)["valuations"][0]
        self.assertIsInstance(valuation["market_value"], str)
        self.assertEqual(Decimal(valuation["market_value"]), Decimal("2.5") * Decimal("11"))
        self.assertEqual(valuation["valuation_date"], "2025-01-03")
        self.assertEqual(Decimal(valuation["price"]), Decimal("11"))

    def test_complete_opening_cash_is_available_in_buy_preview(self):
        actor = 7062
        def add(command, key):
            return commit(actor, prepare(actor, command), idempotency_key=key)
        add({"action":"account","data":{"name":"Opening cash broker","cash_mode":"complete","opening_cash":[{"date":"2025-01-01","currency":"UAH","amount":"100"}]}}, "opening-account")
        account = state(actor)["accounts"][0]["id"]
        add({"action":"instrument","data":{"name":"Synthetic opening share","asset_type":"stock"}}, "opening-instrument")
        instrument = state(actor)["instruments"][0]["id"]
        draft = prepare(actor, {"action":"event","data":{"account_id":account,"instrument_id":instrument,"kind":"buy","trade_date":"2025-01-02","quantity":"2.5","price":"10","currency":"UAH"}})
        preview_cash = draft["preview"]["replay"]["cash"][account]["UAH"]
        commit(actor, draft, idempotency_key="opening-buy")
        self.assertEqual(preview_cash, state(actor)["cash"][account]["UAH"])

    def test_incomplete_broker_does_not_relax_complete_broker_cash(self):
        actor = 7070
        def add(command, key):
            return commit(actor, prepare(actor, command), idempotency_key=key)
        add({"action":"account","data":{"name":"Complete broker","cash_mode":"complete","opening_cash":[{"date":"2025-01-01","currency":"UAH","amount":"100"}]}}, "mixed-complete")
        add({"action":"account","data":{"name":"Partial broker","cash_mode":"incomplete"}}, "mixed-partial")
        accounts = {row["name"]: row["id"] for row in state(actor)["accounts"]}
        add({"action":"instrument","data":{"name":"Mixed-mode share","asset_type":"stock"}}, "mixed-instrument")
        instrument = state(actor)["instruments"][0]["id"]
        add({"action":"event","data":{"account_id":accounts["Partial broker"],"instrument_id":instrument,"kind":"buy","trade_date":"2025-01-02","quantity":"1","price":"10","currency":"UAH"}}, "mixed-partial-buy")
        before = state(actor)
        self.assertEqual(Decimal(before["cash"][accounts["Partial broker"]]["UAH"]), Decimal("-10"))
        command = {"action":"event","data":{"account_id":accounts["Complete broker"],"instrument_id":instrument,"kind":"buy","trade_date":"2025-01-03","quantity":"2","price":"60","currency":"UAH"}}
        with self.assertRaises(DomainError) as preview_error:
            prepare(actor, command)
        self.assertEqual(preview_error.exception.code, "insufficient_cash")
        with self.assertRaises(DomainError) as commit_error:
            commit(actor, command, key="mixed-invalid-buy", expected_revision=before["revision"])
        self.assertEqual(commit_error.exception.code, "insufficient_cash")
        after = state(actor)
        self.assertEqual(after["revision"], before["revision"])
        self.assertEqual(after["events"], before["events"])
        self.assertEqual(after["cash"], before["cash"])

    def test_archiving_closed_broker_keeps_historical_opening_cash(self):
        actor = 7071
        def add(command, key):
            return commit(actor, prepare(actor, command), idempotency_key=key)
        add({"action":"account","data":{"name":"Closed broker","cash_mode":"complete","opening_cash":[{"date":"2025-01-01","currency":"UAH","amount":"100"}]}}, "closed-account")
        account = state(actor)["accounts"][0]["id"]
        add({"action":"event","data":{"account_id":account,"kind":"withdrawal","trade_date":"2025-01-02","amount":"100","currency":"UAH"}}, "closed-withdrawal")
        before = state(actor)
        add({"action":"archive","data":{"account_id":account}}, "closed-archive")
        after = state(actor)
        self.assertEqual(after["accounts"], [])
        self.assertEqual(after["events"], before["events"])
        self.assertEqual(after["cash"], before["cash"])
        self.assertEqual(after["replay"]["cash_modes"][account], "complete")

    def test_malformed_primary_account_id_is_rejected_before_lookup(self):
        actor = 7072
        for bad_id in ("", " 1", "01", True, 1.0, [], -1, "9" * 50):
            with self.subTest(identifier=bad_id):
                with self.assertRaises(DomainError) as raised:
                    prepare(actor, {"action":"account","data":{"name":"Invalid source","linked_account_id":bad_id}})
                self.assertEqual(raised.exception.code, "invalid_linked_account")
        self.assertEqual(state(actor)["accounts"], [])
