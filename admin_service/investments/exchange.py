"""Versioned, lossless CSV packages. Parsing never authorizes or writes records.

The JSON object column is the canonical row: separate fee currencies, references,
raw source rows and rate snapshots survive roundtrip. Human-readable columns are
projections only. Imports must map accounts/instruments and pass confirmed domain
validation; owner/family IDs in a file are never an authorization capability.
"""
from __future__ import annotations

import csv
import hashlib
import io
import json
from copy import deepcopy
from zipfile import BadZipFile, ZIP_DEFLATED, ZipFile

from .money import DomainError
from .filters import INTER_ACCOUNT_TRANSFERS

FORMAT = "vydno-investments-csv-v1"
MAX_BYTES = 8 * 1024 * 1024
MAX_UNPACKED = 32 * 1024 * 1024
MAX_ROWS = 50000
SECTIONS = ("accounts", "instruments", "events", "rates", "prices", "lots",
            "allocations", "annual_results")
COLUMNS = ("id", "kind", "account_id", "instrument_id", "trade_date", "settlement_date",
           "payment_date", "quantity", "price", "currency", "gross", "source", "note", "payload_json")
NUMERIC_COLUMNS = frozenset(("quantity", "price", "gross"))


def _json(value):
    try:
        return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                          allow_nan=False)
    except (TypeError, ValueError, RecursionError) as exc:
        raise DomainError("invalid_package", "Package values must be finite JSON data.") from exc


def _text(value):
    text = "" if value is None else str(value)
    # Prefix also a leading apostrophe so package display text is unambiguous.
    if text.startswith("'") or text.lstrip().startswith(("=", "+", "-", "@")) or text.startswith(("\t", "\r", "\n")):
        return "'" + text
    return text


def _csv_rows(rows):
    out = io.StringIO(newline="")
    writer = csv.DictWriter(out, COLUMNS, lineterminator="\r\n")
    writer.writeheader()
    for row in rows:
        display = {key: _text(row.get(key)) for key in COLUMNS[:-1]}
        # Numeric cells remain numbers only when they match the domain grammar.
        # Arbitrary strings beginning with '-' must still be escaped.
        for key in NUMERIC_COLUMNS:
            value = row.get(key)
            if isinstance(value, str):
                from .money import decimal_value
                try:
                    decimal_value(value, key, signed=True)
                    display[key] = value
                except DomainError:
                    pass
        display["payload_json"] = _json(row)
        writer.writerow(display)
    return out.getvalue().encode("utf-8-sig")


def _validate_sections(data):
    if not isinstance(data, dict) or set(data) - set(SECTIONS):
        raise DomainError("invalid_package", "Unknown package section.")
    count = 0
    for name, rows in data.items():
        if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
            raise DomainError("invalid_package", f"{name}: expected a list of object rows.")
        count += len(rows)
    if count > MAX_ROWS:
        raise DomainError("package_too_large", "The package contains too many rows.")


def export_package(data):
    """Return a ZIP of UTF-8/BOM CSVs and a digest/row-count manifest."""
    _validate_sections(data)
    files = {f"{name}.csv": _csv_rows(data[name]) for name in SECTIONS if name in data}
    if sum(map(len, files.values())) > MAX_UNPACKED:
        raise DomainError("package_too_large", "The unpacked package exceeds its limit.")
    manifest = {"format": FORMAT, "encoding": "utf-8-sig", "delimiter": ",",
                "decimal_separator": ".", "date_format": "YYYY-MM-DD",
                "canonical_column": "payload_json", "display_text_escape": "apostrophe",
                "files": {name: {"sha256": hashlib.sha256(content).hexdigest(),
                                  "rows": len(data[name[:-4]])} for name, content in files.items()}}
    out = io.BytesIO()
    with ZipFile(out, "w", compression=ZIP_DEFLATED) as archive:
        archive.writestr("manifest.json", _json(manifest))
        for name, content in files.items():
            archive.writestr(name, content)
    result = out.getvalue()
    if len(result) > MAX_BYTES:
        raise DomainError("package_too_large", "The compressed package exceeds its limit.")
    return result


def _load_json(text):
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate JSON key")
            result[key] = value
        return result

    def invalid_number(_value):
        raise ValueError("non-finite JSON number")

    return json.loads(text, object_pairs_hook=unique, parse_constant=invalid_number)


def read_package(content):
    """Validate bounded files/checksums; return *untrusted*, unmapped input rows."""
    if not isinstance(content, bytes) or len(content) > MAX_BYTES:
        raise DomainError("package_too_large", "Expected bounded ZIP bytes.")
    try:
        with ZipFile(io.BytesIO(content)) as archive:
            entries = archive.infolist()
            names = [entry.filename for entry in entries]
            allowed = {"manifest.json", *(name + ".csv" for name in SECTIONS)}
            if (len(names) != len(set(names)) or not names or set(names) - allowed
                    or "manifest.json" not in names
                    or any(entry.flag_bits & 1 for entry in entries)
                    or sum(entry.file_size for entry in entries) > MAX_UNPACKED):
                raise ValueError("unsafe archive structure")
            manifest = _load_json(archive.read("manifest.json").decode("utf-8-sig"))
            if (not isinstance(manifest, dict) or manifest.get("format") != FORMAT
                    or manifest.get("delimiter") != "," or manifest.get("decimal_separator") != "."
                    or manifest.get("date_format") != "YYYY-MM-DD"
                    or not isinstance(manifest.get("files"), dict)
                    or set(manifest["files"]) != set(names) - {"manifest.json"}):
                raise ValueError("unsupported manifest")
            result, count = {}, 0
            for filename, descriptor in manifest["files"].items():
                raw = archive.read(filename)
                if (not isinstance(descriptor, dict)
                        or descriptor.get("sha256") != hashlib.sha256(raw).hexdigest()):
                    raise ValueError("CSV digest mismatch")
                reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig"), newline=""), strict=True)
                if tuple(reader.fieldnames or ()) != COLUMNS:
                    raise ValueError("unexpected CSV columns")
                rows = []
                for line in reader:
                    count += 1
                    if count > MAX_ROWS or None in line or any(value is None for value in line.values()):
                        raise ValueError("invalid row width or count")
                    row = _load_json(line["payload_json"])
                    if not isinstance(row, dict):
                        raise ValueError("canonical row must be an object")
                    rows.append(row)
                if type(descriptor.get("rows")) is not int or descriptor["rows"] != len(rows):
                    raise ValueError("CSV row count mismatch")
                result[filename[:-4]] = rows
            _validate_sections(result)
            return result
    except (BadZipFile, UnicodeError, ValueError, KeyError, TypeError, csv.Error,
            RuntimeError, NotImplementedError, RecursionError) as exc:
        raise DomainError("invalid_package", "The CSV package is damaged or unsupported.") from exc


def map_package(data, account_map, instrument_map):
    """Map references only; the service must independently authorize every target.

    File owners, shared scopes and derived outputs can never import authority or
    override recomputed cash/lots. Original rows stay available for audit.
    """
    _validate_sections(data)
    if not isinstance(account_map, dict) or not isinstance(instrument_map, dict):
        raise DomainError("invalid_mapping", "Choose a target account and instrument for every reference.")
    events = deepcopy(data.get("events", []))
    identity = {"owner_user_id", "user_id", "family_id", "scope_id", "workspace_id", "revision", "deleted_at"}
    def target(mapping, value, kind):
        if not isinstance(value, str) or not value:
            raise DomainError("invalid_mapping", "Import references must remain exact nonempty strings.")
        result = mapping.get(value)
        if not isinstance(result, str) or not result:
            raise DomainError("unmapped_reference", f"Map {kind}: {value}.")
        return result
    for row in events:
        original = deepcopy(row)
        for field in identity:
            row.pop(field, None)
        fields = ("account_id", "destination_account_id") if row.get("kind") in INTER_ACCOUNT_TRANSFERS else ("account_id",)
        for field in fields:
            if row.get(field):
                row[field] = target(account_map, row[field], "account")
        if row.get("instrument_id"):
            row["instrument_id"] = target(instrument_map, row["instrument_id"], "instrument")
        row.setdefault("raw_source", original)
    result = {"events": events, "rates": deepcopy(data.get("rates", []))}
    # The dictionary key is a portable row reference, not part of a rate snapshot.
    for snapshot in result["rates"]:
        key = f"{snapshot.get('requested_date')}|{snapshot.get('currency')}"
        if snapshot.get("requested_date") and snapshot.get("currency") and snapshot.get("key") == key:
            snapshot.pop("key")
    result["prices"] = deepcopy(data.get("prices", []))
    for row in result["prices"]:
        row["instrument_id"] = target(instrument_map, row.get("instrument_id"), "instrument")
        for field in identity:
            row.pop(field, None)
    allowed = {"accounts": {"name", "broker", "cash_mode", "opening_cash"},
               "instruments": {"name", "asset_type", "isin", "listings", "tax_classification", "domicile"}}
    for name, mapping in (("accounts", account_map), ("instruments", instrument_map)):
        result[name] = [{"id": target(mapping, row.get("id"), name),
                         **{key: deepcopy(value) for key, value in row.items() if key in allowed[name]}}
                        for row in data.get(name, [])]
    return result


def package_references(data):
    """Enumerate the same canonical references that mapping will actually use."""
    _validate_sections(data)
    accounts = {row["id"] for row in data.get("accounts", []) if row.get("id")}
    instruments = {row["id"] for row in data.get("instruments", []) if row.get("id")}
    for row in data.get("events", []):
        if row.get("account_id"):
            accounts.add(row["account_id"])
        if row.get("kind") in INTER_ACCOUNT_TRANSFERS and row.get("destination_account_id"):
            accounts.add(row["destination_account_id"])
        if row.get("instrument_id"):
            instruments.add(row["instrument_id"])
    instruments.update(row["instrument_id"] for row in data.get("prices", []) if row.get("instrument_id"))
    if any(not isinstance(value, str) for value in accounts | instruments):
        raise DomainError("invalid_mapping", "Import references must remain exact strings.")
    return {"accounts": sorted(accounts), "instruments": sorted(instruments)}


def export_xlsx(data):
    """Human-readable sheets plus exact canonical JSON; never executable cells."""
    from openpyxl import Workbook
    _validate_sections(data)
    workbook = Workbook()
    workbook.remove(workbook.active)
    for name in SECTIONS:
        if name not in data:
            continue
        sheet = workbook.create_sheet(name)
        sheet.append(COLUMNS)
        sheet.freeze_panes = "A2"
        sheet.auto_filter.ref = f"A1:N{max(len(data[name]) + 1, 1)}"
        for row in data[name]:
            values = [str(row.get(key, "")) for key in COLUMNS[:-1]] + [_json(row)]
            if any(len(value) > 32767 for value in values):
                raise DomainError("package_too_large", "An XLSX cell exceeds the lossless text limit; use CSV ZIP.")
            sheet.append(values)
            for cell in sheet[sheet.max_row]:
                cell.data_type = "s"
                cell.number_format = "@"
        for column in ("A", "B", "C", "D", "E", "F", "G", "H", "I", "J", "K", "L", "M"):
            sheet.column_dimensions[column].width = 24
        sheet.column_dimensions["N"].width = 64
    if not workbook.sheetnames:
        workbook.create_sheet("empty")
    stream = io.BytesIO()
    workbook.save(stream)
    return stream.getvalue()


def read_xlsx(content):
    """Read only our canonical object column; never execute or trust display cells."""
    from openpyxl import load_workbook
    from openpyxl.utils.exceptions import InvalidFileException
    if not isinstance(content, bytes) or len(content) > MAX_BYTES:
        raise DomainError("package_too_large", "The workbook exceeds its compressed limit.")
    workbook = None
    try:
        with ZipFile(io.BytesIO(content)) as archive:
            entries = archive.infolist()
            if (len(entries) > 256 or len({item.filename for item in entries}) != len(entries)
                    or sum(item.file_size for item in entries) > MAX_UNPACKED
                    or any(item.flag_bits & 1 for item in entries)):
                raise ValueError("unsafe workbook archive")
        workbook = load_workbook(io.BytesIO(content), read_only=True, data_only=False, keep_links=False)
        if workbook.sheetnames == ["empty"]:
            return {}
        if set(workbook.sheetnames) - set(SECTIONS):
            raise ValueError("unknown canonical section")
        result, count = {}, 0
        for sheet in workbook:
            if sheet.max_column != len(COLUMNS) or sheet.max_row > MAX_ROWS + 1:
                raise ValueError("invalid canonical sheet dimensions")
            rows = sheet.iter_rows(max_col=len(COLUMNS))
            header = next(rows)
            if tuple(cell.value for cell in header) != COLUMNS:
                raise ValueError("canonical columns required")
            result[sheet.title] = []
            for cells in rows:
                count += 1
                cell = cells[-1]
                if count > MAX_ROWS or cell.data_type == "f" or not isinstance(cell.value, str):
                    raise ValueError("invalid canonical row")
                row = _load_json(cell.value)
                if not isinstance(row, dict):
                    raise ValueError("canonical row must be an object")
                result[sheet.title].append(row)
        _validate_sections(result)
        return result
    except (BadZipFile, InvalidFileException, ValueError, KeyError, TypeError, OSError,
            RuntimeError, StopIteration, RecursionError) as exc:
        raise DomainError("invalid_package", "The XLSX workbook is damaged or lacks canonical payloads.") from exc
    finally:
        if workbook is not None:
            workbook.close()


def csv_template():
    stream = io.StringIO(newline="")
    csv.writer(stream, lineterminator="\r\n").writerow(COLUMNS[:-1] + ("sequence",))
    return stream.getvalue().encode("utf-8-sig")


def read_flat_csv(content, *, delimiter=",", decimal_separator="."):
    """Strict, explicit CSV dialect, no locale/date guessing or implicit fees."""
    from .money import decimal_value
    from .engine import iso_date
    if (not isinstance(content, bytes) or len(content) > MAX_BYTES
            or delimiter not in {",", ";", "\t"} or decimal_separator not in {".", ","}
            or delimiter == decimal_separator):
        raise DomainError("invalid_csv_format", "Choose an explicit delimiter and decimal separator.")
    try:
        reader = csv.DictReader(io.StringIO(content.decode("utf-8-sig"), newline=""), delimiter=delimiter, strict=True)
        fields = reader.fieldnames or []
        allowed = set(COLUMNS[:-1]) | {"sequence", "external_id", "tax_date", "source_currency", "target_currency", "source_amount", "target_amount", "withholding", "distribution_class", "source_country"}
        if (not {"id", "kind", "account_id", "trade_date"} <= set(fields)
                or len(fields) != len(set(fields)) or set(fields) - allowed):
            raise ValueError("unknown/missing CSV columns")
        events = []
        for raw in reader:
            if len(events) >= MAX_ROWS or None in raw or any(value is None for value in raw.values()):
                raise ValueError("invalid CSV width/count")
            row = {key: value for key, value in raw.items() if value != ""}
            for key in ("trade_date", "settlement_date", "payment_date", "tax_date"):
                if key in row:
                    iso_date(row[key], key)
            for key in ("quantity", "price", "gross", "source_amount", "target_amount"):
                if key in row:
                    row[key] = row[key].replace(",", ".") if decimal_separator == "," else row[key]
                    decimal_value(row[key], key, signed=True)
            if "sequence" in row:
                row["sequence"] = int(row["sequence"])
                if row["sequence"] < 0:
                    raise ValueError("invalid sequence")
            row["raw_source"] = dict(raw)
            events.append(row)
        return {"events": events}
    except (UnicodeError, ValueError, TypeError, csv.Error) as exc:
        if isinstance(exc, DomainError):
            raise
        raise DomainError("invalid_csv", "Check CSV columns, ISO dates and the explicitly selected number format.") from exc
