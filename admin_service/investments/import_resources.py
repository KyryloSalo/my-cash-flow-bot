"""Unsaved, actor-owned import resources for preview and confirmed atomic commit."""
from uuid import UUID

from .models import Instrument, InvestmentAccount
from .money import DomainError


def plan_resources(scope, package, user_id, validate):
    """File ownership/ledger links are ignored; only a confirmed mapping creates IDs."""
    plan = {"accounts": {str(row.pk): row for row in scope.accounts.filter(voided_at__isnull=True)},
            "instruments": {str(row.pk): row for row in scope.instruments.filter(voided_at__isnull=True)},
            "new_accounts": [], "new_instruments": []}
    specs = (
        ("accounts", InvestmentAccount, "account", ("name", "broker", "cash_mode", "opening_cash")),
        ("instruments", Instrument, "instrument", ("name", "asset_type", "isin", "listings", "tax_classification", "domicile")),
    )
    seen = {}
    for section, model, action, allowed in specs:
        rows = package.get(section, [])
        if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
            raise DomainError("invalid_import", "Resource metadata must be object rows.")
        for row in rows:
            identifier = row.get("id")
            try:
                if not isinstance(identifier, str) or str(UUID(identifier)) != identifier:
                    raise ValueError("noncanonical mapping ID")
            except (ValueError, AttributeError) as exc:
                raise DomainError("invalid_import_mapping", "Choose an exact target UUID for each resource.") from exc
            values = {key: row[key] for key in allowed if key in row}
            if section == "accounts":
                values.setdefault("cash_mode", "incomplete")
            if (section, identifier) in seen and seen[(section, identifier)] != values:
                raise DomainError("invalid_import_mapping", "Conflicting metadata for a new resource.")
            if identifier in plan[section]:
                if section == "accounts" and plan[section][identifier].archived_at:
                    raise DomainError("forbidden", "An imported account is archived.")
                continue
            if model.objects.filter(pk=identifier).exists():
                raise DomainError("forbidden", "An import target belongs to another workspace.")
            seen[(section, identifier)] = values
            validate({"action": action, "data": values})
            for field in model._meta.fields:
                if field.name in values and field.max_length:
                    if not isinstance(values[field.name], str) or len(values[field.name]) > field.max_length:
                        raise DomainError("invalid_import", "Imported resource text exceeds its field limit.")
            instance = model(id=identifier, scope=scope, owner_user_id=int(user_id),
                             family_id=scope.family_id, **values)
            plan[section][identifier] = instance
            plan["new_" + section].append(instance)
    return plan
