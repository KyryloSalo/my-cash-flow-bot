"""Canonical export projections built from authoritative investment state."""
from copy import deepcopy

from .money import wire


def _allocations(replay):
    rows = []
    for event_id, event in (replay.get("events") or {}).items():
        if not isinstance(event, dict):
            continue
        for index, allocation in enumerate(event.get("allocations") or []):
            if not isinstance(allocation, dict):
                continue
            row = deepcopy(allocation)
            row.setdefault("id", f"allocation:{event_id}:{index}")
            row["event_id"] = event.get("id", event_id)
            row["event_kind"] = event.get("kind")
            if event.get("kind") == "sell":
                row["sell_event_id"] = row["event_id"]
            elif event.get("kind") == "position_transfer":
                row["transfer_event_id"] = row["event_id"]
            for key in ("account_id", "instrument_id", "trade_date", "currency"):
                if key in event:
                    row[key] = event[key]
            if row.get("buy_id") is not None:
                row.setdefault("buy_event_id", row["buy_id"])
            rows.append(row)
    return rows


def _annual_results(data, scope):
    from .policies import get_policy
    from .tax import annual_tax

    replay = data.get("replay") or {}
    replay_events = replay.get("events") or {}
    # Annual projections require the authoritative completed replay; malformed
    # test/draft rows remain primary inputs but do not become guessed tax output.
    years = sorted({int(str(row.get("trade_date", ""))[:4]) for row in replay_events.values()
                    if isinstance(row, dict) and str(row.get("trade_date", ""))[:4].isdigit()
                    and row.get("kind")})
    instruments = data.get("instruments", [])
    results = []
    for year in years:
        base = {"year": year, "scope": scope, "scope_type": scope.get("type", "personal")}
        try:
            policy = get_policy(year)
        except ValueError:
            results.append({**base, "status": "unavailable", "complete": False,
                            "policy_status": "unsupported_year",
                            "message": "No reviewed policy is available for this year."})
            continue
        calculation = annual_tax(replay, year, policy, history_confirmed=False,
                                 today=None, instruments=instruments)
        results.append({**base, **calculation, "policy_status": "supported" if policy.get("verified") else "unverified"})
    return results


def journal_package(data, events):
    """Limit a journal extract to its rows and their direct references.

    Portfolio-wide balances, valuations, rates and annual results cannot be
    attributed to a filtered journal. Include both ends of a matched transfer.
    """
    from .exchange import SECTIONS, package_references

    references = package_references({"events": events})
    package = {name: [] for name in SECTIONS}
    package["events"] = events
    for section in ("accounts", "instruments"):
        ids = set(references[section])
        package[section] = [row for row in data.get(section, []) if row["id"] in ids]
    return package


def build_export_package(data, *, scope=None, include_annual=True):
    """Create CSV/XLSX input sections plus derived, explicitly non-authoritative sections."""
    scope = scope or {"type": "personal", "partial": False}
    replay = data.get("replay") or {}
    rates = data.get("rates", {})
    if isinstance(rates, dict):
        rates = [{"key": key, **value} for key, value in rates.items()]
    package = {key: deepcopy(data.get(key, [])) for key in ("accounts", "instruments", "prices")}
    package.update({"events": deepcopy(data.get("events", [])), "rates": deepcopy(rates),
                    "lots": deepcopy(replay.get("lots", [])),
                    "allocations": _allocations(replay),
                    "annual_results": _annual_results(data, scope) if include_annual else []})
    return package
