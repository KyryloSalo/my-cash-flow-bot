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


def journal_predicates(source, query, *, private_dates=False):
    start = end = None
    if private_dates and (query.get('from') or query.get('to')):
        from django.utils.timezone import localdate
        from .money import iso_date
        start = iso_date(query['from'], 'from').isoformat() if query.get('from') else None
        end = iso_date(query.get('to'), 'to').isoformat()
        if end > localdate().isoformat() or (start and start > end):
            raise DomainError('invalid_date', 'Перевірте межі періоду.')
    account, year, kind = (query.get(key, "") for key in ("account_id", "year", "kind"))
    event_id = query.get('event_id') if private_dates else None
    search = _search_text(query.get("search", ""))
    matched_instruments = {row["id"] for row in source["instruments"]
                           if any(search in term for term in _instrument_search_terms(row))} if search else set()
    selected_accounts = {account} if account else set()

    def matches_account(row):
        return ((not start or row['trade_date'] >= start) and (not end or row['trade_date'] <= end)
                and event_matches_accounts(row, selected_accounts))

    def matches(row):
        return (matches_account(row)
                and (event_id is None or row['id'] == event_id)
                and (not year or row["trade_date"].startswith(year))
                and (not kind or (row["kind"] in TRANSFERS if kind == "transfer" else row["kind"] == kind))
                and (not search or row.get("instrument_id") in matched_instruments))

    return matches_account, matches


def page_state(source, query, *, private_dates=False):
    annual = private_dates and query.get('capital_year') == '1'
    if annual:
        year = query.get('year', '')
        if not (len(year) == 4 and year.isascii() and year.isdecimal() and int(year) >= 1900):
            raise DomainError('invalid_year', 'Оберіть звітний рік.', field='year')
        # The annual projection is independent of journal searches and date windows.
        if any(query.get(key) for key in ('search', 'kind', 'from', 'to', 'event_id')):
            raise DomainError('invalid_filter', 'Річний звіт не підтримує фільтри журналу.')
    matches_account, matches = journal_predicates(source, query, private_dates=private_dates)
    page = page_number(query, "page")
    size = page_number(query, "page_size", 50, 100)
    rows = [row for row in reversed(source["events"]) if matches(row)]
    visible = rows[(page - 1) * size:page * size]
    result = dict(source)
    if private_dates and ('pnl_from' in query or 'pnl_to' in query):
        from django.utils.timezone import localdate
        from .dashboard_periods import custom_window
        from .money import iso_date
        first = iso_date(query.get('pnl_from'), 'pnl_from')
        last = iso_date(query.get('pnl_to'), 'pnl_to')
        if not first <= last <= localdate():
            raise DomainError('invalid_date', 'Перевірте межі періоду.')
        periods = source.get('dashboard_periods', {})
        custom = custom_window(source, first.isoformat(), last.isoformat())
        result['dashboard_periods'] = {**periods, 'windows': {**periods.get('windows', {}), 'custom': custom}}
    from .chart_trades import chart_trades
    result['chart_trades'] = chart_trades(source, account_id=query.get('account_id', ''))
    result["events"] = list(reversed(visible))
    result["event_years"] = sorted({row["trade_date"][:4] for row in source["events"]}, reverse=True)
    result["event_page"] = {"page": page, "page_size": size, "total": len(rows), "total_unfiltered": len(source["events"]), "has_more": page * size < len(rows)}
    result["funding_events"] = [row for row in reversed(source["events"]) if row["kind"] in TRANSFERS and matches_account(row)][:50]
    replay = source.get("replay", {})
    if annual:
        from .capital_year import annual_summary
        result['annual'] = annual_summary(replay, rows, query['year'], page_number(query, 'sale_page'), size)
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
