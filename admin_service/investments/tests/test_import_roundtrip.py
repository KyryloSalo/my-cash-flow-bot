"""Portable import must use the engine's canonical references, never file authority."""
from copy import deepcopy
from decimal import Decimal
from io import BytesIO
import unittest
import uuid

from django.test import TestCase

from investments import exchange
from investments.money import DomainError


class CanonicalTransferMappingTests(unittest.TestCase):
    def package(self):
        return {"accounts": [{"id": "a", "name": "Sender", "cash_mode": "complete",
                              "opening_cash": [{"date": "2025-01-01", "currency": "UAH", "amount": "100"}],
                              "owner_user_id": 999, "linked_account_id": 123},
                             {"id": "b", "name": "Recipient", "cash_mode": "complete"}],
                "instruments": [{"id": "i", "name": "ETF", "asset_type": "etf", "isin": "EXACT", "owner_user_id": 999}],
                "events": [{"id": "transfer", "kind": "position_transfer", "account_id": "a",
                            "destination_account_id": "b", "instrument_id": "i",
                            "from_account_id": "not-an-endpoint", "to_account_id": "not-an-endpoint"}],
                "prices": [{"instrument_id": "i", "date": "2025-01-03", "currency": "UAH", "price": "11.001"}],
                "lots": [{"untrusted": True}]}

    def test_mapping_remaps_canonical_destination_and_all_price_inputs(self):
        original = self.package()
        before = deepcopy(original)
        mapped = exchange.map_package(original, {"a": "A", "b": "B"}, {"i": "I"})
        self.assertEqual(mapped["events"][0]["destination_account_id"], "B")
        self.assertEqual(mapped["prices"][0]["instrument_id"], "I")
        self.assertEqual(mapped["accounts"][0]["opening_cash"], original["accounts"][0]["opening_cash"])
        self.assertEqual(mapped["instruments"][0]["isin"], "EXACT")
        self.assertNotIn("owner_user_id", mapped["accounts"][0])
        self.assertNotIn("linked_account_id", mapped["accounts"][0])
        self.assertNotIn("lots", mapped)
        self.assertEqual(original, before)

    def test_destination_needs_explicit_mapping_and_aliases_are_not_references(self):
        package = self.package()
        package["accounts"] = package["accounts"][:1]
        with self.assertRaises(DomainError) as caught:
            exchange.map_package(package, {"a": "A"}, {"i": "I"})
        self.assertEqual(caught.exception.code, "unmapped_reference")
        mapped = exchange.map_package(package, {"a": "A", "b": "B"}, {"i": "I"})
        self.assertEqual(mapped["events"][0]["from_account_id"], "not-an-endpoint")
        self.assertEqual(mapped["events"][0]["to_account_id"], "not-an-endpoint")

    def test_local_fx_ignores_unrelated_destination_and_alias_fields(self):
        package = {"events": [{"id": "fx", "kind": "fx", "account_id": "a",
                                "destination_account_id": "unrelated", "to_account_id": "unrelated"}]}
        mapped = exchange.map_package(package, {"a": "A"}, {})
        self.assertEqual(mapped["events"][0]["account_id"], "A")
        self.assertEqual(mapped["events"][0]["destination_account_id"], "unrelated")

    def test_canonical_xlsx_roundtrips_exact_payload_and_rejects_display_only_workbook(self):
        original = self.package()
        self.assertEqual(exchange.read_xlsx(exchange.export_xlsx(original)), original)
        from openpyxl import Workbook
        workbook = Workbook()
        workbook.active.title = "events"
        workbook.active.append(["id", "kind"])
        workbook.active.append(["e", "buy"])
        content = BytesIO()
        workbook.save(content)
        with self.assertRaises(DomainError):
            exchange.read_xlsx(content.getvalue())


    def test_xlsx_rejects_executable_payload_and_oversized_cell_without_truncation(self):
        from openpyxl import load_workbook
        data = exchange.export_xlsx({"events": [{"id": "e"}]})
        workbook = load_workbook(BytesIO(data))
        workbook["events"].cell(2, len(exchange.COLUMNS), "=1+1")
        stream = BytesIO()
        workbook.save(stream)
        with self.assertRaises(DomainError):
            exchange.read_xlsx(stream.getvalue())
        with self.assertRaises(DomainError):
            exchange.export_xlsx({"events": [{"id": "e", "note": "x" * 32768}]})

    def test_mapping_does_not_repair_nontextual_identifiers(self):
        for identifier in (7, True, ["a"]):
            with self.subTest(identifier=identifier), self.assertRaises(DomainError):
                exchange.map_package({"events": [{"id": "e", "kind": "buy", "account_id": identifier}]},
                                     {str(identifier): "owned-account"}, {})


class ImportParseReferenceTests(unittest.TestCase):
    def test_csv_and_xlsx_parse_include_canonical_destination_and_price_only_instrument(self):
        import base64
        import json
        from types import SimpleNamespace
        from unittest.mock import patch
        from django.test import RequestFactory
        from investments import views
        package = {"events": [{"id": "e", "kind": "cash_transfer", "account_id": "a",
                    "destination_account_id": "b", "to_account_id": "fake"}],
                   "prices": [{"instrument_id": "price-only", "price": "1", "currency": "UAH", "date": "2025-01-01"}]}
        for extension, content in (("zip", exchange.export_package(package)), ("xlsx", exchange.export_xlsx(package))):
            with self.subTest(extension=extension), patch.object(views, "_access", return_value=SimpleNamespace(pk=94200)):
                request = RequestFactory().post("/", json.dumps({"filename": "restore." + extension,
                    "content": base64.b64encode(content).decode()}), content_type="application/json")
                response = views.import_parse(request)
                self.assertEqual(response.status_code, 200, response.content)
                parsed = json.loads(response.content)
                self.assertEqual(parsed["references"], {"accounts": ["a", "b"], "instruments": ["price-only"]})
                self.assertTrue(parsed["requires_confirmation"])


class ConfirmedPortableImportTests(TestCase):
    @classmethod
    def setUpClass(cls):
        from investments.tests.finance_fixtures import ensure_finance_schema
        ensure_finance_schema()
        super().setUpClass()

    def setUp(self):
        from investments.services import state
        from users.models import TelegramUser
        self.source_user = 94201
        for user in (self.source_user, 94210, 94211, 94220, 94221, 94230, 94231, 94232, 94233, 94234):
            TelegramUser.objects.create(tg_user_id=user, first_name="Synthetic import")
        for name in ("Sender", "Recipient"):
            self.confirm(self.source_user, {"action": "account", "data": {"name": name,
                "cash_mode": "complete", "opening_cash": ([{"date": "2024-12-31", "currency": "UAH", "amount": "1000.1234"}, {"date": "2024-12-31", "currency": "USD", "amount": "10"}] if name == "Sender" else [])}}, name)
        accounts = {row["name"]: row["id"] for row in state(self.source_user)["accounts"]}
        self.a, self.b = accounts["Sender"], accounts["Recipient"]
        self.confirm(self.source_user, {"action": "instrument", "data": {"name": "Точний ETF", "asset_type": "etf",
            "isin": "EXACT", "listings": [{"ticker": "ET", "exchange": "TEST", "currency": "UAH"}]}}, "asset")
        self.i = state(self.source_user)["instruments"][0]["id"]
        rows = [
            {"kind": "buy", "account_id": self.a, "quantity": "1.50000001", "price": "100.12",
             "fees": [{"amount": "0.09", "currency": "UAH"}, {"amount": "0.1", "currency": "USD", "paid_date": "2025-01-01"}],
             "rate_snapshots": [{"currency": "USD", "requested_date": "2025-01-01", "effective_date": "2025-01-01", "value": "40", "source": "synthetic-portable-test"}]},
            {"kind": "cash_transfer", "account_id": self.a, "destination_account_id": self.b, "amount": "10.01"},
            {"kind": "position_transfer", "account_id": self.a, "destination_account_id": self.b, "quantity": "0.5"},
            {"kind": "sell", "account_id": self.b, "quantity": "0.25", "price": "120.99", "fees": []},
            {"kind": "dividend", "account_id": self.b, "gross": "2.05", "withheld": "0.2", "fees": []},
            {"kind": "deposit", "account_id": self.a, "amount": "50.25", "fees": [{"amount": "1.25", "currency": "UAH"}]},
            {"kind": "withdrawal", "account_id": self.a, "amount": "20.10", "fees": []},
            {"kind": "fx", "account_id": self.a, "amount": "5", "to_currency": "USD", "to_amount": "4.8", "fees": []},
            {"kind": "split", "account_id": self.b, "instrument_id": self.i, "ratio": "2", "fees": []},
            {"kind": "reverse_split", "account_id": self.b, "instrument_id": self.i, "ratio": "0.5", "fees": []},
        ]
        for n, row in enumerate(rows, 1):
            self.confirm(self.source_user, {"action": "event", "data": {"trade_date": f"2025-01-{n:02}",
                "currency": "UAH", "instrument_id": self.i, **row}}, f"event-{n}")
        self.confirm(self.source_user, {"action": "price", "data": {"instrument_id": self.i, "currency": "UAH",
            "price": "111.0000000001", "date": "2025-01-06", "source": "manual"}}, "price")
        self.original = state(self.source_user)
        self.package = {name: deepcopy(self.original[name]) for name in ("accounts", "instruments", "events", "prices")}
        self.package["rates"] = list(self.original["rates"].values())

    def confirm(self, user, command, key):
        from investments.services import commit, prepare
        draft = prepare(user, command)
        return commit(user, draft["command"], key=key, expected_revision=draft["revision"])

    def db_snapshot(self):
        from accounts.models import Account
        from transactions.models import Transaction
        from investments.models import InvestmentScope, InvestmentAccount, Instrument, InvestmentEvent, PriceSnapshot, ImportBatch, IdempotencyReceipt
        return {model.__name__: list(model._default_manager.order_by("pk").values())
                for model in (InvestmentScope, InvestmentAccount, Instrument, InvestmentEvent, PriceSnapshot, ImportBatch, IdempotencyReceipt, Account, Transaction)}

    def test_csv_and_xlsx_empty_workspace_confirm_roundtrip_duplicates_and_rollback(self):
        from investments.services import state, prepare, commit
        from investments.models import InvestmentEvent
        for index, (exporter, parser) in enumerate(((exchange.export_package, exchange.read_package), (exchange.export_xlsx, exchange.read_xlsx))):
            with self.subTest(format=index):
                user = 94210 + index
                self.assertEqual(state(user)["events"], [])
                account_map = {old: str(uuid.uuid4()) for old in (self.a, self.b)}
                instrument_map = {self.i: str(uuid.uuid4())}
                decoded = parser(exporter(self.package))
                self.assertEqual(decoded, self.package)
                mapped = exchange.map_package(decoded, account_map, instrument_map)
                command = {"action": "import", "data": {"package": mapped}}
                before = self.db_snapshot()
                draft = prepare(user, command)
                self.assertEqual(self.db_snapshot(), before, "Preview must not persist even resource metadata.")
                self.assertEqual(len(draft["preview"]["proposed_events"]), len(self.package["events"]))
                imported = commit(user, draft["command"], key="restore", expected_revision=draft["revision"])
                from transactions.models import Transaction
                mirrors = Transaction.objects.filter(tg_user_id=user, source="investments", type="income")
                self.assertEqual(mirrors.count(), 1, "Imported dividend must share the normal primary-ledger path.")
                self.assertEqual(mirrors.get().amount, Decimal("2.05"))
                withheld = Transaction.objects.get(tg_user_id=user, source="investments", metadata__posting_key="dividend_withheld")
                self.assertEqual(withheld.amount, Decimal("0.2"))
                event_map = {row.external_id: str(row.id) for row in InvestmentEvent.objects.filter(scope__owner_user_id=user)}
                remap = {**account_map, **instrument_map, **event_map}
                def normalized(value):
                    if isinstance(value, dict):
                        return {remap.get(key, key): normalized(item) for key, item in value.items() if key != "owner_user_id"}
                    if isinstance(value, list):
                        return [normalized(item) for item in value]
                    if isinstance(value, str):
                        for old, new in remap.items():
                            value = value.replace(old, new)
                    return value
                self.assertEqual(imported["cash"], normalized(self.original["cash"]))
                self.assertEqual(sorted(imported["positions"], key=lambda row: row["account_id"]), sorted(normalized(self.original["positions"]), key=lambda row: row["account_id"]))
                self.assertEqual(imported["prices"], normalized(self.original["prices"]))
                self.assertEqual(sorted(imported["replay"]["lots"], key=lambda row: row["id"]),
                                 sorted(normalized(self.original["replay"]["lots"]), key=lambda row: row["id"]))
                self.assertEqual(len(imported["events"]), len(self.original["events"]))
                self.assertEqual(imported["rates"], self.original["rates"])
                old_sale = next(row for row in self.original["replay"]["events"].values() if row["kind"] == "sell")
                new_sale = next(row for row in imported["replay"]["events"].values() if row["kind"] == "sell")
                for field in ("gross_uah", "cost_uah", "profit_uah", "allocations"):
                    self.assertEqual(new_sale[field], normalized(old_sale[field]), field)
                before = self.db_snapshot()
                self.assertEqual(commit(user, draft["command"], key="restore", expected_revision=0), imported)
                self.assertEqual(self.db_snapshot(), before, "Retry must return the same receipt without writes.")
                duplicate = prepare(user, command)
                self.assertEqual(duplicate["preview"]["proposed_events"], [])
                self.assertEqual(len(duplicate["preview"]["events"]), len(self.package["events"]))
                conflict = deepcopy(command)
                conflict["data"]["package"]["events"][0]["quantity"] = "999"
                before = self.db_snapshot()
                with self.assertRaises(DomainError):
                    prepare(user, conflict)
                with self.assertRaises(DomainError):
                    commit(user, conflict, key="bad", expected_revision=imported["revision"])
                self.assertEqual(self.db_snapshot(), before, "Rejected import must leave every related table unchanged.")

    def test_invalid_portable_batch_rolls_back_new_resources_and_all_related_records(self):
        from uuid import uuid4
        from investments.services import commit, prepare, state
        for index, (writer, reader) in enumerate(((exchange.export_package, exchange.read_package),
                                                (exchange.export_xlsx, exchange.read_xlsx))):
            with self.subTest(format=index):
                user = 94220 + index
                state(user)
                account_map = {row["id"]: str(uuid4()) for row in self.package["accounts"]}
                instrument_map = {row["id"]: str(uuid4()) for row in self.package["instruments"]}
                mapped = exchange.map_package(reader(writer(self.package)), account_map, instrument_map)
                mapped["events"][-1].update(kind="sell", quantity="999", price="1")
                command = {"action": "import", "data": {"package": mapped}}
                before = self.db_snapshot()
                with self.assertRaises(DomainError) as raised:
                    prepare(user, command)
                self.assertEqual(raised.exception.code, "oversell")
                self.assertEqual(self.db_snapshot(), before)
                with self.assertRaises(DomainError) as raised:
                    commit(user, command, key="rejected-import", expected_revision=0)
                self.assertEqual(raised.exception.code, "oversell")
                self.assertEqual(self.db_snapshot(), before)

    def test_dividend_correction_import_remaps_original_id_and_duplicate_is_noop(self):
        from investments.services import commit, prepare, state
        from investments.models import InvestmentEvent
        user = 94230
        state(user)
        account_map = {row["id"]: str(uuid.uuid4()) for row in self.package["accounts"]}
        instrument_map = {self.i: str(uuid.uuid4())}
        package = exchange.map_package(self.package, account_map, instrument_map)
        dividend = next(row for row in package["events"] if row["kind"] == "dividend")
        correction = {"id": "correction-source", "external_id": "correction-source", "kind": "dividend_correction", "account_id": dividend["account_id"], "instrument_id": dividend["instrument_id"], "trade_date": "2025-01-20", "currency": "UAH", "original_event_id": dividend["id"], "gross_delta": "-1", "withheld_delta": "0", "withheld_currency": "UAH", "withheld_date": "2025-01-20", "source_country": "US", "fees": []}
        package["events"].append(correction)
        draft = prepare(user, {"action": "import", "data": {"package": package}})
        result = commit(user, draft, key="correction-import", expected_revision=draft["revision"])
        saved = InvestmentEvent.objects.get(scope__owner_user_id=user, external_id="correction-source")
        original = InvestmentEvent.objects.get(scope__owner_user_id=user, external_id=dividend["id"])
        self.assertEqual(saved.payload["original_event_id"], str(original.id))
        before = state(user)
        self.assertEqual(commit(user, draft, key="correction-import", expected_revision=0), result)
        self.assertEqual(state(user)["events"], before["events"])

    def test_canonical_rate_keys_do_not_change_primary_snapshots(self):
        from investments.exporting import build_export_package
        from investments.services import prepare, commit, state
        package = build_export_package(self.original)
        self.assertTrue(all("key" in row for row in package["rates"]))
        formats = ((exchange.export_package, exchange.read_package),
                   (exchange.export_xlsx, exchange.read_xlsx))
        for index, (writer, reader) in enumerate(formats):
            with self.subTest(format=index):
                user = 94233 + index
                state(user)
                mapped = exchange.map_package(reader(writer(package)),
                    {row["id"]: str(uuid.uuid4()) for row in package["accounts"]},
                    {row["id"]: str(uuid.uuid4()) for row in package["instruments"]})
                draft = prepare(user, {"action": "import", "data": {"package": mapped}})
                restored = commit(user, draft, key="canonical-rate-restore")
                self.assertEqual(restored["rates"], self.original["rates"])

    def test_dividend_correction_preserves_distinct_source_and_broker_identities(self):
        from investments.services import commit, prepare, state
        from investments.models import InvestmentEvent
        user = 94232
        state(user)
        account_map = {row["id"]: str(uuid.uuid4()) for row in self.package["accounts"]}
        package = exchange.map_package(self.package, account_map, {self.i: str(uuid.uuid4())})
        dividend = next(row for row in package["events"] if row["kind"] == "dividend")
        dividend["external_id"] = "broker-dividend-7"
        package["events"].append({
            "id": "source-correction-id", "external_id": "broker-correction-8",
            "kind": "dividend_correction", "account_id": dividend["account_id"],
            "instrument_id": dividend["instrument_id"], "trade_date": "2025-01-20",
            "currency": "UAH", "original_event_id": dividend["id"],
            "gross_delta": "-1", "withheld_delta": "0", "withheld_currency": "UAH",
            "withheld_date": "2025-01-20", "source_country": "US", "fees": [],
        })
        command = {"action": "import", "data": {"package": package}}
        draft = prepare(user, command)
        first = commit(user, draft, key="distinct-identity-import")
        saved = InvestmentEvent.objects.get(scope__owner_user_id=user, external_id="broker-correction-8")
        original = InvestmentEvent.objects.get(scope__owner_user_id=user, external_id="broker-dividend-7")
        self.assertNotEqual(str(original.pk), dividend["id"])
        self.assertEqual(saved.payload["original_event_id"], str(original.pk))
        repeated = prepare(user, command)
        self.assertEqual(repeated["preview"]["proposed_events"], [])
        second = commit(user, repeated, key="distinct-identity-reimport")
        self.assertEqual(second["events"], first["events"])
        self.assertEqual(second["cash"], first["cash"])
        self.assertEqual(second["replay"], first["replay"])

    def test_dividend_correction_rejects_wrong_account_link(self):
        from investments.services import prepare, state
        user = 94231
        state(user)
        account_map = {row["id"]: str(uuid.uuid4()) for row in self.package["accounts"]}
        instrument_map = {self.i: str(uuid.uuid4())}
        package = exchange.map_package(self.package, account_map, instrument_map)
        dividend = next(row for row in package["events"] if row["kind"] == "dividend")
        other = next(row for row in package["accounts"] if row["id"] != dividend["account_id"])["id"]
        package["events"].append({"id": "bad-correction", "external_id": "bad-correction", "kind": "dividend_correction", "account_id": other, "instrument_id": dividend["instrument_id"], "trade_date": "2025-01-20", "currency": "UAH", "original_event_id": dividend["id"], "gross_delta": "-1", "withheld_delta": "0", "withheld_currency": "UAH", "withheld_date": "2025-01-20", "source_country": "US", "fees": []})
        with self.assertRaises(DomainError) as raised:
            prepare(user, {"action": "import", "data": {"package": package}})
        self.assertEqual(raised.exception.code, "invalid_original_event")
    def test_mapping_cannot_use_resource_ids_owned_by_another_workspace(self):
        from investments.services import prepare, state
        user = 94220
        state(user)
        mapped = exchange.map_package(self.package, {row["id"]: row["id"] for row in self.package["accounts"]},
                                      {row["id"]: row["id"] for row in self.package["instruments"]})
        before = self.db_snapshot()
        with self.assertRaises(DomainError) as raised:
            prepare(user, {"action": "import", "data": {"package": mapped}})
        self.assertEqual(raised.exception.code, "forbidden")
        self.assertEqual(self.db_snapshot(), before)
