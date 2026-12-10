"""Actual PostgreSQL transfer boundaries; supplied owner claims grant no access."""
from django.test import TestCase
from django.db import connection
from django.utils import timezone
from decimal import Decimal
from users.models import TelegramUser
from investments.models import IdempotencyReceipt
from investments.money import DomainError
from investments.services import commit, prepare, state
from investments.tests.finance_fixtures import ensure_finance_schema


class TransferAuthorizationTests(TestCase):
    @classmethod
    def setUpClass(cls):
        ensure_finance_schema()
        super().setUpClass()

    def setUp(self):
        self.counter = 0
        for uid in (16001, 16002):
            TelegramUser.objects.create(tg_user_id=uid, base_currency="UAH")
        self.add(16001, "account", {"name":"Source","cash_mode":"complete","opening_cash":[{"date":"2025-01-01","currency":"UAH","amount":"100"}]})
        self.add(16002, "account", {"name":"Other private broker","cash_mode":"complete"})
        self.source = state(16001)["accounts"][0]["id"]
        self.destination = state(16002)["accounts"][0]["id"]
        self.add(16001, "instrument", {"name":"Synthetic stock","isin":"US0000000001","ticker":"SYN","currency":"UAH","asset_type":"stock","tax_classification":"ordinary-stock"})
        self.instrument = state(16001)["instruments"][0]["id"]
        self.add(16001, "event", {"account_id":self.source,"instrument_id":self.instrument,"kind":"buy","trade_date":"2025-01-02","quantity":"2","price":"10","currency":"UAH"})

    def add(self, actor, action, data, family_id=None):
        self.counter += 1
        return commit(actor, prepare(actor, {"action":action,"data":data}, family_id=family_id), key=f"transfer-fixture-{self.counter}", family_id=family_id)

    def test_even_family_owner_cannot_disguise_a_cross_person_cash_transfer(self):
        from users.models import TelegramUser
        for uid in (17001, 17002):
            TelegramUser.objects.get_or_create(tg_user_id=uid)
        now = timezone.now()
        with connection.cursor() as cursor:
            cursor.execute("INSERT INTO families (id,name,owner_user_id,status,created_at,updated_at) VALUES (97,'Transfer family',17001,'active',%s,%s)", [now,now])
            for uid, role in ((17001,"owner"),(17002,"member")):
                cursor.execute("INSERT INTO family_members (family_id,user_id,role,status,joined_at,created_at,updated_at) VALUES (97,%s,%s,'active',%s,%s,%s)", [uid,role,now,now,now])
        self.add(17001, "account", {"name":"Alice","cash_mode":"complete","opening_cash":[{"date":"2025-01-01","currency":"UAH","amount":"100"}]}, family_id=97)
        self.add(17002, "account", {"name":"Bob","cash_mode":"complete"}, family_id=97)
        before = state(17001, family_id=97)
        accounts = {row["name"]:row["id"] for row in before["accounts"]}
        receipts = IdempotencyReceipt.objects.count()
        command = {"action":"event","data":{"account_id":accounts["Alice"],"destination_account_id":accounts["Bob"],"kind":"cash_transfer","trade_date":"2025-01-02","amount":"10","currency":"UAH","owner_id":17001,"destination_owner_id":17001}}
        with self.assertRaises(DomainError) as denied:
            commit(17001, command, key="disguised-owner-transfer", expected_revision=before["revision"], family_id=97)
        self.assertEqual(denied.exception.code, "invalid_transfer")
        self.assertEqual(state(17001, family_id=97), before)
        self.assertEqual(IdempotencyReceipt.objects.count(), receipts)

    def test_position_destination_must_belong_to_the_authorized_scope(self):
        before_source, before_destination = state(16001), state(16002)
        receipts = IdempotencyReceipt.objects.count()
        command = {"action":"event","data":{"account_id":self.source,"destination_account_id":self.destination,"instrument_id":self.instrument,"kind":"position_transfer","trade_date":"2025-01-03","quantity":"1","currency":"UAH","owner_id":16001,"destination_owner_id":16001}}
        with self.assertRaises(DomainError) as denied:
            commit(16001, command, key="foreign-position-target", expected_revision=before_source["revision"])
        self.assertEqual(denied.exception.code, "forbidden")
        self.assertEqual(state(16001), before_source)
        self.assertEqual(state(16002), before_destination)
        self.assertEqual(IdempotencyReceipt.objects.count(), receipts)

    def test_own_transfers_bind_owner_and_preserve_lot_history_and_cash(self):
        self.add(16001, "account", {"name":"Own destination","cash_mode":"complete"})
        before = state(16001)
        destination = next(a["id"] for a in before["accounts"] if a["name"] == "Own destination")
        command = {"action":"event","data":{"account_id":self.source,"destination_account_id":destination,"instrument_id":self.instrument,"kind":"position_transfer","trade_date":"2025-01-03","quantity":"1","currency":"UAH","owner_id":99999,"destination_owner_id":88888}}
        draft = prepare(16001, command)
        self.assertEqual((draft["command"]["data"]["owner_id"], draft["command"]["data"]["destination_owner_id"]), (16001,16001))
        self.assertEqual(command["data"]["owner_id"], 99999)
        commit(16001, draft, key="own-position-transfer")
        after = state(16001)
        self.assertEqual(after["cash"], before["cash"])
        original = before["replay"]["lots"][0]
        for lot in after["replay"]["lots"]:
            self.assertEqual(lot["acquired_date"], original["acquired_date"])
            self.assertEqual(lot["buy_id"], original["buy_id"])
            self.assertEqual(lot["origin_account_id"], original["origin_account_id"])
        self.assertEqual(sum(Decimal(lot["cost_uah"]) for lot in after["replay"]["lots"]), Decimal(original["cost_uah"]))
        self.add(16001, "event", {"account_id":self.source,"destination_account_id":destination,"kind":"cash_transfer","trade_date":"2025-01-04","amount":"10","currency":"UAH"})
        final = state(16001)
        self.assertEqual(sum(Decimal(v) for row in final["cash"].values() for v in row.values()), sum(Decimal(v) for row in before["cash"].values() for v in row.values()))
        transfers = [row for row in final["replay"]["events"].values() if row["kind"] in {"cash_transfer","position_transfer"}]
        self.assertTrue(all("profit_uah" not in row for row in transfers))
