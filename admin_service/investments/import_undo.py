"""Explicit import effect index and dependency-aware, audit-preserving undo."""
import hashlib
import json
import re
from uuid import UUID

from django.core.serializers.json import DjangoJSONEncoder
from django.core.exceptions import ValidationError
from django.db import transaction
from django.db.models import Q
from django.utils import timezone

from .filters import INTER_ACCOUNT_TRANSFERS
from .models import ImportBatch
from .money import DomainError


_SHA256 = re.compile(r"[0-9a-f]{64}")
_UUID_SECTIONS = ("events", "created_accounts", "created_instruments", "created_prices")
_INTEGER_SECTIONS = ("ledger", "primary_accounts")
_REFERENCE_LISTS = ("used_event_ids", "used_price_ids", "touched_account_ids", "touched_instrument_ids")


def _uuid_identifier(value):
    try:
        return isinstance(value, str) and str(UUID(value)) == value
    except (ValueError, AttributeError):
        return False


def _integer_identifier(value):
    if not isinstance(value, str) or len(value) > 20:
        return False
    try:
        number = int(value)
        return str(number) == value and -(2 ** 63) <= number < 2 ** 63
    except ValueError:
        return False


def _digest_map(value, identifier):
    return isinstance(value, dict) and all(identifier(key) and isinstance(digest, str)
        and _SHA256.fullmatch(digest) for key, digest in value.items())


def _uuid_list(value):
    return isinstance(value, list) and all(_uuid_identifier(item) for item in value) and len(set(value)) == len(value)


def index_problem(effects):
    """Validate the entire immutable v2 shape without querying or repairing IDs."""
    members = {"version", "causal_baseline", "rate_snapshots", *_UUID_SECTIONS, *_INTEGER_SECTIONS, *_REFERENCE_LISTS}
    if not isinstance(effects, dict) or set(effects) != members:
        return "effects.members"
    if type(effects["version"]) is not int or effects["version"] != 2:
        return "effects.version"
    for section in _UUID_SECTIONS + _INTEGER_SECTIONS:
        identifier = _uuid_identifier if section in _UUID_SECTIONS else _integer_identifier
        if not _digest_map(effects[section], identifier):
            return "effects." + section
    for section in _REFERENCE_LISTS:
        if not _uuid_list(effects[section]):
            return "effects." + section
    baseline = effects["causal_baseline"]
    if not isinstance(baseline, dict) or set(baseline) != {"events", "prices", "ledger", "batch_ids"}:
        return "effects.causal_baseline"
    for section in ("events", "prices", "ledger"):
        identifier = _integer_identifier if section == "ledger" else _uuid_identifier
        if not _digest_map(baseline[section], identifier):
            return "effects.causal_baseline." + section
    if not _uuid_list(baseline["batch_ids"]):
        return "effects.causal_baseline.batch_ids"
    if not isinstance(effects["rate_snapshots"], list):
        return "effects.rate_snapshots"
    for entry in effects["rate_snapshots"]:
        if (not isinstance(entry, dict) or set(entry) != {"slot", "sha256"}
            or not isinstance(entry["slot"], list) or len(entry["slot"]) != 2
            or not all(isinstance(part, str) and part for part in entry["slot"])
            or not isinstance(entry["sha256"], str) or not _SHA256.fullmatch(entry["sha256"])):
            return "effects.rate_snapshots"
    return None


def require_index(effects):
    problem = index_problem(effects)
    if problem:
        raise DomainError("import_undo_unavailable", "Індекс імпорту неповний або непідтримуваний; дані й аудит збережено.", field=problem)
    return effects


def complete_index(effects):
    return index_problem(effects) is None


def summaries(scope, user_id, can_manage):
    return [{"id": str(row.pk), "status": row.status, "event_count": len(row.row_ids),
             "created_at": row.created_at.isoformat(),
             "can_undo": row.status == "committed" and complete_index(row.effects)
                and can_manage(scope, row.actor_user_id, user_id)}
            for row in scope.import_batches.order_by("-created_at", "-id")]


def fingerprint(row):
    encoded = json.dumps(row, sort_keys=True, separators=(",", ":"), cls=DjangoJSONEncoder)
    return hashlib.sha256(encoded.encode()).hexdigest()


def records(queryset, ignored_fields=()):
    return {str(row["id"]): fingerprint({key: value for key, value in row.items() if key not in ignored_fields})
            for row in queryset.order_by("pk").values()}


def primary_activity(primary_ids):
    from transactions.models import Transaction
    # Keep out-of-scope rows visible to the anomaly guard; never filter them away.
    return Transaction.objects.filter(Q(account_id__in=primary_ids)
        | Q(from_account_id__in=primary_ids) | Q(to_account_id__in=primary_ids))


def event_dependencies(scope, accounts, instruments, *, rates=False):
    query = scope.events.filter(deleted_at__isnull=True)
    if rates:
        return query
    return query.filter(Q(account_id__in=accounts) | Q(payload__instrument_id__in=instruments)
        | (Q(kind__in=INTER_ACCOUNT_TRANSFERS) & Q(payload__destination_account_id__in=accounts)))


def price_dependencies(scope, instruments, *, rates=False):
    query = scope.prices.filter(voided_at__isnull=True)
    return query if rates else query.filter(instrument_id__in=instruments)


def snapshot_records(snapshots):
    return [{"slot": [row.get("requested_date"), row.get("currency")], "sha256": fingerprint(row)}
            for row in snapshots if isinstance(row, dict)]


def check_baseline(queryset, baseline, reason):
    for identifier, digest in records(queryset).items():
        if baseline.get(identifier) != digest:
            dependency(reason, identifier)


def capture(scope, resources, event_ids, new_price_ids, used_event_ids, used_price_ids, *, rates=()):
    from accounts.models import Account
    from transactions.models import Transaction
    events = scope.events.filter(pk__in=event_ids)
    accounts = {str(row.pk) for row in resources["new_accounts"]}
    instruments = {str(row.pk) for row in resources["new_instruments"]}
    for event in scope.events.filter(pk__in=used_event_ids):
        accounts.add(str(event.account_id))
        if event.kind in INTER_ACCOUNT_TRANSFERS:
            accounts.add(event.payload["destination_account_id"])
        if event.payload.get("instrument_id"):
            instruments.add(event.payload["instrument_id"])
    instruments.update(str(row.instrument_id) for row in scope.prices.filter(pk__in=used_price_ids))
    ledger = Transaction.all_objects.filter(metadata__investment_event_id__in=event_ids)
    primary_ids = list(ledger.exclude(account_id=None).values_list("account_id", flat=True))
    baseline = {
        "events": records(event_dependencies(scope, accounts, instruments, rates=bool(rates)).exclude(pk__in=event_ids)),
        "prices": records(price_dependencies(scope, instruments, rates=bool(rates)).exclude(pk__in=new_price_ids)),
        "ledger": records(primary_activity(primary_ids).exclude(pk__in=ledger.values_list("pk", flat=True))),
        "batch_ids": sorted(str(pk) for pk in scope.import_batches.filter(status="committed").values_list("pk", flat=True)),
    }
    return require_index({"version": 2, "events": records(events), "causal_baseline": baseline,
        "rate_snapshots": snapshot_records(rates),
        "created_accounts": records(scope.accounts.filter(pk__in=[row.pk for row in resources["new_accounts"]])),
        "created_instruments": records(scope.instruments.filter(pk__in=[row.pk for row in resources["new_instruments"]])),
        "created_prices": records(scope.prices.filter(pk__in=new_price_ids)),
        "ledger": records(ledger), "primary_accounts": records(Account.objects.filter(pk__in=primary_ids), ("updated_at",)),
        "used_event_ids": sorted(set(used_event_ids)), "used_price_ids": sorted(set(used_price_ids)),
        "touched_account_ids": sorted(accounts), "touched_instrument_ids": sorted(instruments)})


def get_batch(scope, batch_id, user_id, can_manage, *, lock=False):
    try:
        parsed = ImportBatch._meta.pk.clean(batch_id, None)
        if not isinstance(batch_id, str) or str(parsed) != batch_id:
            raise ValueError("Batch IDs must be exact canonical UUIDs.")
    except (ValidationError, ValueError, TypeError) as error:
        raise DomainError("invalid_import_batch", "Оберіть коректний пакет імпорту.") from error
    query = scope.import_batches.select_for_update() if lock else scope.import_batches
    batch = query.filter(pk=batch_id).first()
    if batch is None or not can_manage(scope, batch.actor_user_id, user_id):
        raise DomainError("forbidden", "Цей пакет імпорту недоступний для скасування.")
    if batch.status != "committed":
        raise DomainError("import_already_undone", "Цей імпорт уже скасовано.")
    require_index(batch.effects)
    return batch


def plan(scope, batch_id, user_id, can_manage, *, lock=False):
    from accounts.models import Account
    from transactions.models import Transaction
    batch = get_batch(scope, batch_id, user_id, can_manage, lock=lock)
    effects = batch.effects
    queries = {"events": scope.events, "created_accounts": scope.accounts,
               "created_instruments": scope.instruments, "created_prices": scope.prices,
               "ledger": Transaction.all_objects, "primary_accounts": Account.objects}
    for section, query in queries.items():
        if lock:
            query = query.select_for_update()
        expected = effects.get(section)
        if not isinstance(expected, dict):
            raise DomainError("import_undo_unavailable", "Індекс імпорту неповний.")
        ignored = ("updated_at",) if section == "primary_accounts" else ()
        if records(query.filter(pk__in=expected), ignored) != expected:
            dependency("changed_" + section)
    events = list(scope.events.filter(pk__in=effects["events"]))
    for event in events:
        if not can_manage(scope, event.owner_user_id, user_id):
            raise DomainError("forbidden", "Власник операції не дозволяє її скасування.")
    # The fingerprint loop already locks primary cash in commit mode.  Causality
    # is compared to a captured graph, never inferred from wall-clock timestamps.
    if snapshot_records(batch.rates) != effects["rate_snapshots"]:
        dependency("changed_rate_snapshots")
    baseline = effects["causal_baseline"]
    primary_ids = list(effects["primary_accounts"])
    activity = primary_activity(primary_ids).exclude(pk__in=effects["ledger"])
    allowed_scope = (Q(family_id__isnull=True, tg_user_id=scope.owner_user_id)
        if scope.family_id is None else Q(family_id=scope.family_id))
    if activity.exclude(allowed_scope).exists():
        dependency("primary_ledger_scope_anomaly")
    check_baseline(activity, baseline["ledger"], "changed_or_new_primary_ledger_activity")
    affected_accounts = set(effects.get("touched_account_ids", [])) | set(effects["created_accounts"])
    affected_instruments = set(effects.get("touched_instrument_ids", [])) | set(effects["created_instruments"])
    other_events = event_dependencies(scope, affected_accounts, affected_instruments,
        rates=bool(batch.rates)).exclude(pk__in=effects["events"])
    check_baseline(other_events, baseline["events"], "dependent_operation")
    prices = price_dependencies(scope, affected_instruments, rates=bool(batch.rates)).exclude(pk__in=effects["created_prices"])
    check_baseline(prices, baseline["prices"], "dependent_price")
    for later in scope.import_batches.filter(status="committed").exclude(pk=batch.pk).exclude(pk__in=baseline["batch_ids"]):
        later_effects = require_index(later.effects)
        if (set(later_effects["used_event_ids"]) & set(effects["events"])
                or set(later_effects["used_price_ids"]) & set(effects["created_prices"])
                or rate_keys(batch.rates) & rate_keys(later.rates)):
            dependency("dependent_import", str(later.pk))
    return batch, events


def rate_keys(snapshots):
    return {(row.get("requested_date"), row.get("currency")) for row in snapshots if isinstance(row, dict)}


def dependency(reason, reference=None):
    raise DomainError("import_undo_dependency", "Імпорт має змінені записи або пізніші залежності. Спершу перегляньте їх; автоматичне скасування зупинено.", field=reason, event_id=reference)


@transaction.atomic
def apply(scope, batch_id, user_id, can_manage):
    from .ledger import remove_ledger_posting
    batch, events = plan(scope, batch_id, user_id, can_manage, lock=True)
    now = timezone.now()
    for event in events:
        remove_ledger_posting(event=event, account=event.account, actor_user_id=user_id)
        event.deleted_at = now
        event.revision += 1
        event.save(update_fields=["deleted_at", "revision"])
    for query, section in ((scope.accounts, "created_accounts"), (scope.instruments, "created_instruments"), (scope.prices, "created_prices")):
        expected_ids = batch.effects[section]
        changed = query.filter(scope=scope, owner_user_id=batch.actor_user_id,
            family_id=scope.family_id, pk__in=expected_ids, voided_at__isnull=True).update(voided_at=now)
        if changed != len(expected_ids):
            dependency("write_count_" + section)
    batch.status = "undone"
    batch.undo = {"actor_user_id": int(user_id), "at": now.isoformat(), "scope_revision": scope.revision + 1,
                  "preserved_artifact_ids": list(scope.artifacts.values_list("pk", flat=True))}
    batch.undo["preserved_artifact_ids"] = [str(pk) for pk in batch.undo["preserved_artifact_ids"]]
    batch.save(update_fields=["status", "undo"])
    return batch
