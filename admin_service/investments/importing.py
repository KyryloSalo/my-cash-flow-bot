"""One identity and comparison rule for both import preview and atomic commit."""
from .money import DomainError


def import_identity(row):
    for field in ("id", "external_id"):
        if row.get(field) is not None and not isinstance(row[field], str):
            raise DomainError("invalid_import", "Import identifiers must remain exact strings.")
    value = row.get("external_id") or row.get("id")
    if not isinstance(value, str) or not value or not isinstance(row.get("account_id"), str):
        raise DomainError("invalid_import", "An imported event needs textual identity and account.")
    return value


def import_payload(row):
    ignored = {"id", "revision", "owner_user_id", "family_id", "created_at", "deleted_at", "raw_source"}
    result = {key: value for key, value in row.items() if key not in ignored}
    result["external_id"] = import_identity(row)
    return result


def index_import_event(index, row, *, source_id=None):
    for value in (import_identity(row), row.get("id"), source_id):
        if value:
            index[(row["account_id"], value)] = row


def identical_import(index, row):
    current = index.get((row["account_id"], import_identity(row)))
    if current is None and row.get("id"):
        current = index.get((row["account_id"], row["id"]))
    if current is None:
        return False
    if import_payload(current) != import_payload(row):
        raise DomainError("import_conflict", "An existing import identity has different contents.", event_id=row.get("id"))
    return True
