"""Bounded HTTP presentation; complete financial/export state is unchanged."""
from unicodedata import normalize

from .money import DomainError
from .filters import event_matches_accounts

TRANSFERS = {"deposit", "withdrawal", "fx", "cash_transfer", "position_transfer"}


def _search_text(value):
    return " ".join(normalize("NFKC", value or "").lower().split()) if isinstance(value, str) else ""


def _instrument_search_terms(instrument):
    yield _search_text(instrument.get("name"))
    listings = instrument.get("listings")
    if isinstance(listings, list):
        for listing in listings:
            if isinstance(listing, dict):
                listing = listing.get("ticker") or listing.get("symbol")
            yield _search_text(listing)


def page_number(query, key, default=1, maximum=1000000):
    try:
        value = int(query.get(key, default))
    except (TypeError, ValueError):
        raise DomainError("invalid_page", "Invalid page number.", field=key)
    if not 1 <= value <= maximum:
        raise DomainError("invalid_page", "Invalid page number.", field=key)
    return value


def page_state(source, query):
    page = page_number(query, "page")
    size = page_number(query, "page_size", 50, 100)
    account, year, kind = (query.get(key, "") for key in ("account_id", "year", "kind"))
    search = _search_text(query.get("search", ""))
    matched_instruments = {row["id"] for row in source["instruments"]
                           if any(search in term for term in _instrument_search_terms(row))} if search else set()
    selected_accounts = {account} if account else set()

    def matches_account(row):
        return event_matches_accounts(row, selected_accounts)

    def matches(row):
        return (matches_account(row)
                and (not year or row["trade_date"].startswith(year))
                and (not kind or (row["kind"] in TRANSFERS if kind == "transfer" else row["kind"] == kind))
                and (not search or row.get("instrument_id") in matched_instruments))

    rows = [row for row in reversed(source["events"]) if matches(row)]
    visible = rows[(page - 1) * size:page * size]
    result = dict(source)
    from .chart_trades import chart_trades
    result['chart_trades'] = chart_trades(source, account_id=account)
    result["events"] = list(reversed(visible))
    result["event_years"] = sorted({row["trade_date"][:4] for row in source["events"]}, reverse=True)
    result["event_page"] = {"page": page, "page_size": size, "total": len(rows), "total_unfiltered": len(source["events"]), "has_more": page * size < len(rows)}
    result["funding_events"] = [row for row in reversed(source["events"]) if row["kind"] in TRANSFERS and matches_account(row)][:50]
    replay = source.get("replay", {})
    result["replay"] = {key: value for key, value in replay.items() if key not in {"events", "lots", "cash_movements"}}
    result["replay"]["events"] = {row["id"]: replay.get("events", {}).get(row["id"], row) for row in visible + result["funding_events"]}
    result["replay"]["lots"] = []
    result["rates"] = {}
    position = query.get("position", "")
    if position:
        lots = [row for row in replay.get("lots", []) if "|".join(str(row.get(key, "")) for key in ("account_id", "instrument_id", "currency")) == position]
        lot_page = page_number(query, "lot_page")
        result["replay"]["lots"] = lots[(lot_page - 1) * size:lot_page * size]
        result["lot_page"] = {"page": lot_page, "total": len(lots), "has_more": lot_page * size < len(lots)}
    return result
