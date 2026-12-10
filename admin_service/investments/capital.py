"""Read-only broker capital, distinct from tax cost and primary-account balances.

A quote values a holding; it never creates acquisition cost or a cash movement.
Archived accounts remain economic assets. Unknown cash/quotes are not zero.
"""
from collections import defaultdict
from contextlib import contextmanager
from datetime import date
from decimal import Decimal, localcontext

from django.db import transaction
from django.utils import timezone

from .models import InvestmentScope
from .money import PRECISION, ZERO, wire


def merge_capital_rows(*groups):
    """Aggregate exact per-currency amounts before presentation rounding."""
    totals = defaultdict(lambda: ZERO)
    with localcontext() as context:
        context.prec = PRECISION
        for rows in groups:
            for row in rows:
                totals[row["currency"]] += Decimal(row["total"])
        return [{"currency": currency, "total": amount} for currency, amount in sorted(totals.items())]


@contextmanager
def capital_snapshot(user_id, family_id=None):
    """Hold existing scope locks across the primary and broker capital reads.

    Funding commits acquire the same scope lock before touching primary balances.
    Do not create a portfolio or any financial row on this read path.
    """
    from .services import _require_family_member

    with transaction.atomic():
        scopes = InvestmentScope.objects.filter(is_demo=False)
        if family_id is None:
            scopes = scopes.filter(owner_user_id=int(user_id), family_id__isnull=True)
        else:
            _require_family_member(int(user_id), int(family_id))
            scopes = scopes.filter(family_id=int(family_id))
        scopes = list(scopes.select_for_update().order_by("id"))
        yield _project(scopes, as_of=timezone.localdate())


def _project(scopes, *, as_of):
    from .services import _replay
    from .snapshots import cached_capital_replay

    totals = defaultdict(lambda: ZERO)
    cash_rows, positions, warnings = [], [], []
    account_count = 0
    missing_price = incomplete_cash = stale_price = False
    with localcontext() as context:
        context.prec = PRECISION
        for scope in scopes:
            accounts = list(scope.accounts.filter(voided_at__isnull=True).order_by("id"))
            if not accounts:
                continue
            account_count += len(accounts)
            incomplete_cash = incomplete_cash or any(a.cash_mode != "complete" for a in accounts)
            projected = cached_capital_replay(
                scope, as_of, accounts,
                lambda: _replay(scope, as_of=as_of, include_audit=False))
            if scope.events.filter(deleted_at__isnull=True, trade_date__gt=as_of).exists():
                warnings.append("future_events_require_review")
            if any(date.fromisoformat(row.get("date") or a.created_at.date().isoformat()) > as_of
                   for a in accounts for row in (a.opening_cash or [])):
                warnings.append("future_opening_cash_requires_review")
            for account_id, balances in projected.get("cash", {}).items():
                for currency, amount in balances.items():
                    cash_rows.append({"account_id": account_id, "currency": currency, "amount": amount})
                    totals[currency] += Decimal(amount)
            latest_quotes = {}
            for quote in scope.prices.filter(price_date__lte=as_of, voided_at__isnull=True).order_by("-price_date", "-created_at", "-id"):
                latest_quotes.setdefault((str(quote.instrument_id), quote.currency), quote)
            for position in projected.get("positions", []):
                quantity = Decimal(position["quantity"])
                if quantity <= ZERO:
                    continue
                quote = latest_quotes.get((position["instrument_id"], position["currency"]))
                row = {"account_id": position["account_id"], "instrument_id": position["instrument_id"],
                       "quantity": position["quantity"], "cost": position["cost_currency"],
                       "cost_currency": position["currency"], "market_value": None,
                       "currency": None, "price_date": None, "source": None,
                       "unrealized_pnl": None, "valuation_status": "missing"}
                if quote is None:
                    missing_price = True
                else:
                    value = quantity * quote.price
                    stale = quote.price_date < as_of
                    stale_price = stale_price or stale
                    row.update(market_value=wire(value), currency=quote.currency,
                               price_date=quote.price_date.isoformat(), source=quote.source,
                               valuation_status="stale" if stale else "available")
                    if (quote.currency == position["currency"] and position["cost_currency"] is not None
                            and not position.get("cost_currency_excludes_foreign_fees")):
                        row["unrealized_pnl"] = wire(value - Decimal(position["cost_currency"]))
                    totals[quote.currency] += value
                positions.append(row)
        if incomplete_cash:
            warnings.append("incomplete_cash_history")
        if missing_price:
            warnings.append("unpriced_positions")
        if stale_price:
            warnings.append("dated_market_prices")
        status = "empty" if not account_count else "available"
        if stale_price:
            status = "stale"
        if missing_price:
            status = "unpriced"
        if incomplete_cash or any(w.startswith("future_") for w in warnings):
            status = "incomplete"
        return {"status": status, "as_of": as_of.isoformat(), "account_count": account_count,
                "totals": wire(dict(sorted(totals.items()))),
                "cash": cash_rows, "positions": positions, "warnings": sorted(set(warnings)),
                "rows": wire([{"currency": currency, "total": amount} for currency, amount in sorted(totals.items())])}
