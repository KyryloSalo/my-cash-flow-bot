from decimal import Decimal
from collections import defaultdict
from decimal import localcontext
from django.db import transaction
from django.utils import timezone
from .demo import demo_selected
from .money import DomainError, PRECISION, ZERO, decimal_value, money_round
from .postings import posting_plan
from .funding import funding_source_id


def sync_ledger_posting(*, event, account, actor_user_id):
    """Reconcile one event's typed postings and actual primary cash atomically."""
    return _reconcile(event, account, actor_user_id, remove=event.deleted_at is not None)


def remove_ledger_posting(*, event, account, actor_user_id):
    """Reverse persisted effects, never effects guessed from a replacement payload."""
    return _reconcile(event, account, actor_user_id, remove=True)


def _cash_effect(tx):
    metadata = tx.metadata or {}
    if "primary_cash_effect" in metadata:
        return decimal_value(metadata["primary_cash_effect"], "primary_cash_effect", signed=True)
    # Existing pre-reconciliation mirrors really did change this account.
    return -tx.amount if tx.type == "expense" else tx.amount if tx.type == "income" else ZERO


def _reconcile(event, account, actor_user_id, *, remove):
    if account.scope.is_demo:
        if account.linked_account_id is not None or event.payload.get("source_account_id") is not None:
            raise DomainError("demo_no_primary_accounts", "Demo operations cannot use real accounts.")
        return None
    from accounts.models import Account
    from transactions.models import Transaction

    funding = event.kind in {"deposit", "withdrawal"} and not remove
    current_id = funding_source_id(event.payload, account.linked_account_id) if funding else None
    if not remove and event.revision == 1 and not current_id and not posting_plan(event, account):
        return None
    with transaction.atomic(), localcontext() as context:
        context.prec = PRECISION
        old = list(Transaction.all_objects.select_for_update().filter(
            metadata__investment_event_id=str(event.id), is_deleted=False))
        ids = {tx.account_id for tx in old if tx.account_id is not None}
        if current_id is not None:
            ids.add(current_id)
        primary = {item.pk: item for item in Account.objects.select_for_update().filter(pk__in=ids).order_by("pk")}
        source = primary.get(current_id)
        if current_id is not None:
            authorized = source is not None and source.is_active
            if account.family_id is None:
                authorized = authorized and source.family_id is None and source.tg_user_id == int(actor_user_id)
            else:
                authorized = authorized and source.family_id == account.family_id
            if not authorized:
                raise DomainError("forbidden", "The primary funding source is not accessible.")
        plans = [] if remove else posting_plan(event, account, source.currency if source else None)
        deltas = defaultdict(lambda: ZERO)
        for tx in old:
            if tx.account_id is not None:
                deltas[tx.account_id] -= _cash_effect(tx)
        for plan in plans:
            if plan["primary_id"] is not None:
                if plan["primary_id"] not in primary:
                    raise DomainError("invalid_funding_source", "The primary account no longer exists.")
                deltas[plan["primary_id"]] += plan["effect"]
        field = Account._meta.get_field("balance")
        limit = Decimal(10) ** (field.max_digits - field.decimal_places)
        balances = {}
        for key, delta in deltas.items():
            balances[key] = money_round(primary[key].balance + delta)
            if abs(balances[key]) >= limit:
                raise DomainError("balance_overflow", "The primary balance exceeds its supported precision.")
        for tx in old:
            tx.is_deleted = True
            tx.deleted_at = timezone.now()
            tx.deleted_by_user_id = int(actor_user_id)
            tx.save(update_fields=["is_deleted", "deleted_at", "deleted_by_user_id"])
        created = []
        for plan in plans:
            fields = {key: value for key, value in plan.items()
                      if key not in {"key", "primary_id", "effect", "details"}}
            metadata = {"investment_event_id": str(event.id), "posting_key": plan["key"],
                        "broker_account_id": str(account.pk), "owner_user_id": event.owner_user_id,
                        "primary_cash_effect": str(plan["effect"]),
                        "source_account_id": plan["primary_id"],
                        "amount_exact": str(plan["amount"]), "details": plan.get("details", {})}
            created.append(Transaction.all_objects.create(tg_user_id=event.owner_user_id,
                family_id=account.family_id, account_id=plan["primary_id"], source="investments",
                created_by_user_id=int(actor_user_id), metadata=metadata, **fields))
        for key, balance in balances.items():
            primary[key].balance = balance
            primary[key].save(update_fields=["balance", "updated_at"])
        return created[0] if created else None


def available_ledger_accounts(user_id, family_id=None):
    """Read existing Vydno accounts without granting investment access."""
    if demo_selected():
        return []
    from accounts.models import Account
    qs = Account.objects.filter(is_active=True, account_type__isnull=False)
    if family_id is None:
        qs = qs.filter(tg_user_id=int(user_id), family_id__isnull=True)
    else:
        qs = qs.filter(family_id=int(family_id))
    return [{"id": a.id, "name": a.label, "currency": a.currency} for a in qs.order_by("id")]


LEGACY_ACCOUNT_TYPES = ("investment", "crypto")


def legacy_investment_accounts(user_id, family_id=None):
    if demo_selected():
        return []
    from accounts.models import Account
    qs = Account.objects.filter(is_active=True, account_type__isnull=False)
    if family_id is None:
        qs = qs.filter(tg_user_id=int(user_id), family_id__isnull=True)
    else:
        qs = qs.filter(family_id=int(family_id))
    from .portfolio_context import real_selected
    if real_selected():
        from .models import InvestmentAccount
        linked = InvestmentAccount.objects.filter(
            scope__is_demo=False, voided_at__isnull=True, linked_account_id__isnull=False,
        ).values("linked_account_id")
        qs = qs.filter(account_type__in=LEGACY_ACCOUNT_TYPES).exclude(pk__in=linked)
    return [{"id": a.id, "name": a.label, "value": a.balance, "currency": a.currency} for a in qs.order_by("id")]
