"""Real PostgreSQL concurrency acceptance; never infer this from sequential tests."""
import queue
import threading
from decimal import Decimal

from django.db import close_old_connections, connection, connections
from django.test import TransactionTestCase

from investments.models import IdempotencyReceipt, Instrument, InvestmentAccount, InvestmentEvent
from investments.money import DomainError
from investments.services import commit, prepare, state
from investments.tests.finance_fixtures import ensure_finance_schema
from users.models import TelegramUser


class ConcurrentOversellTests(TransactionTestCase):
    @classmethod
    def setUpClass(cls):
        ensure_finance_schema()
        super().setUpClass()

    def test_simultaneous_confirmations_cannot_sell_the_same_inventory_twice(self):
        if connection.vendor != "postgresql":
            self.skipTest("Requires real PostgreSQL row locks and independent connections")
        uid = 99150138
        TelegramUser.objects.create(tg_user_id=uid, base_currency="UAH")
        self.addCleanup(lambda: TelegramUser.objects.filter(pk=uid).delete())

        def confirm(action, data, key):
            return commit(uid, prepare(uid, {"action": action, "data": data}), idempotency_key=key)

        confirm("account", {"name": "Concurrent broker", "cash_mode": "complete",
                "opening_cash": [{"currency": "UAH", "amount": "1000", "date": "2025-01-01"}]}, "broker")
        account = InvestmentAccount.objects.get(scope__owner_user_id=uid)
        confirm("instrument", {"name": "Concurrent equity", "asset_type": "stock"}, "instrument")
        instrument = Instrument.objects.get(scope__owner_user_id=uid)
        common = {"account_id": str(account.pk), "instrument_id": str(instrument.pk), "currency": "UAH"}
        confirm("event", {**common, "kind": "buy", "trade_date": "2025-01-02", "sequence": 0,
                "quantity": "10", "price": "10"}, "buy")
        sale = {**common, "kind": "sell", "trade_date": "2025-01-03", "sequence": 1,
                "quantity": "6", "price": "20"}
        drafts = [prepare(uid, {"action": "event", "data": sale}) for _ in range(2)]
        receipts_before = IdempotencyReceipt.objects.filter(scope=account.scope).count()
        events_before = InvestmentEvent.objects.filter(scope=account.scope).count()
        barrier, results = threading.Barrier(2), queue.Queue()

        def worker(draft, key):
            close_old_connections()
            try:
                with connections["default"].cursor() as cursor:
                    cursor.execute("SET statement_timeout = 10000")
                barrier.wait(timeout=10)
                commit(uid, draft, idempotency_key=key)
                results.put(("committed", None))
            except DomainError as error:
                results.put(("rejected", error.code))
            except Exception as error:
                results.put(("unexpected", type(error).__name__))
            finally:
                connections.close_all()

        threads = [threading.Thread(target=worker, args=(draft, f"sell-{index}"), daemon=True)
                   for index, draft in enumerate(drafts)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=20)
        self.assertFalse(any(thread.is_alive() for thread in threads), "Concurrent confirmation did not finish")
        outcomes = [results.get_nowait() for _ in threads]
        self.assertCountEqual(outcomes, [("committed", None), ("rejected", "revision_conflict")])
        final = state(uid)
        self.assertEqual(Decimal(final["positions"][0]["quantity"]), Decimal("10") - Decimal("6"))
        self.assertEqual(Decimal(final["positions"][0]["cost_currency"]), Decimal("4") * Decimal("10"))
        self.assertEqual(Decimal(final["cash"][str(account.pk)]["UAH"]),
                         Decimal("1000") - Decimal("10") * Decimal("10") + Decimal("6") * Decimal("20"))
        self.assertEqual(InvestmentEvent.objects.filter(scope=account.scope).count(), events_before + 1)
        self.assertEqual(IdempotencyReceipt.objects.filter(scope=account.scope).count(), receipts_before + 1)
