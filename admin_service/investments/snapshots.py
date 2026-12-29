"""Bounded, process-local acceleration of disposable HTTP read projections.

This cache never authorizes access or stores financial truth. Callers must resolve
and authorize the scope before every invocation. Financial writes and tax/report
snapshots continue to use uncached services and the database.
"""
import hashlib
import json
import pickle
from datetime import date

from django.core.cache.backends.locmem import LocMemCache

from .ledger import available_ledger_accounts, legacy_investment_accounts

projection_cache = LocMemCache("investment-http-projections-v1", {
    "TIMEOUT": 60, "OPTIONS": {"MAX_ENTRIES": 4, "CULL_FREQUENCY": 2},
})
MAX_PROJECTION_BYTES = 16 * 1024 * 1024

capital_cache = LocMemCache("investment-capital-replay-v1", {
    "TIMEOUT": 60, "OPTIONS": {"MAX_ENTRIES": 8, "CULL_FREQUENCY": 2},
})


def cached_capital_replay(scope, as_of, accounts, build):
    """Reuse arithmetic only, after authorization and while holding the scope lock.

    Supported investment writes advance the scope revision. Account opening cash
    can also be maintained independently, so include its exact live inputs. The
    caller still reads primary balances, quotes and future-event warnings live.
    Calendar changes invalidate future-event/opening-cash cutoffs immediately.
    """
    opening = [{"id": str(account.pk), "cash_mode": account.cash_mode,
                "opening_cash": account.opening_cash,
                "created_at": account.created_at.isoformat()} for account in accounts]
    digest = hashlib.sha256(json.dumps(opening, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    key = f"capital-v1:{scope.pk}:{scope.revision}:{as_of.isoformat()}:{digest}"
    result = capital_cache.get(key)
    if result is not None:
        return result
    result = build()
    pending = any(row.get("code") == "missing_rate" for row in result.get("warnings", []))
    if not pending and len(pickle.dumps(result, protocol=pickle.HIGHEST_PROTOCOL)) <= MAX_PROJECTION_BYTES:
        if type(scope).objects.filter(pk=scope.pk, revision=scope.revision).exists():
            capital_cache.set(key, result)
    return result


def cached_projection(scope, user_id, family_id, build):
    from .portfolio_context import real_selected
    key = f"v2:{real_selected()}:{scope.pk}:{scope.revision}:{int(user_id)}:{date.today().isoformat()}"
    result = projection_cache.get(key)
    if result is not None:
        # These records also change outside the investment revision boundary.
        result["ledger_accounts"] = available_ledger_accounts(user_id, family_id)
        result["legacy_accounts"] = legacy_investment_accounts(user_id, family_id)
        return result

    result = build()
    # A pending NBU lookup must be retryable immediately, not after a cache TTL.
    pending = any(row.get("code") == "missing_rate" for row in result.get("warnings", []))
    if not pending and len(pickle.dumps(result, protocol=pickle.HIGHEST_PROTOCOL)) <= MAX_PROJECTION_BYTES:
        # Do not publish a mixed projection if a concurrent write advanced it.
        unchanged = type(scope).objects.filter(pk=scope.pk, revision=scope.revision).exists()
        if unchanged:
            projection_cache.set(key, result)
    return result
