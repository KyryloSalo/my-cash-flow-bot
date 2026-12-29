import hashlib, json
from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from copy import deepcopy
from datetime import date, timedelta
from types import SimpleNamespace
from decimal import Decimal, localcontext
from django.db import IntegrityError, transaction, connection, close_old_connections, connections
from django.utils import timezone
from .demo import selected_scope_id
from .portfolio_context import capital_selected, real_selected
from .engine import replay
from .funding import funding_source_id
from .importing import identical_import, import_identity, import_payload, index_import_event
from .money import DomainError, PRECISION, decimal_value, iso_date, wire
from .models import IdempotencyReceipt, ImportBatch, Instrument, InvestmentAccount, InvestmentEvent, InvestmentProfile, InvestmentScope, PriceSnapshot
from .ledger import available_ledger_accounts, legacy_investment_accounts, sync_ledger_posting, remove_ledger_posting

_ACTIONS = {"account", "instrument", "event", "price", "archive", "legacy_link", "profile", "import", "import_undo"}
_EVENT_KINDS = {"buy", "sell", "interest", "dividend", "dividend_correction", "deposit", "withdrawal", "fee", "opening_position", "opening_cash", "position_transfer", "cash_transfer", "fx", "split", "reverse_split", "unsupported_corporate_action"}

def _scope_query(user_id, family_id=None):
    demo_id = selected_scope_id(user_id, family_id)
    if demo_id is not None:
        return InvestmentScope.objects.filter(pk=demo_id, owner_user_id=user_id, family_id__isnull=True, is_demo=True)
    query = InvestmentScope.objects.filter(is_demo=False)
    return query.filter(family_id=family_id) if family_id is not None else query.filter(owner_user_id=user_id, family_id__isnull=True)


def _scope(user_id, family_id=None):
    owner, family = int(user_id), (int(family_id) if family_id is not None else None)
    demo_id = selected_scope_id(owner, family)
    if family is not None:
        owner = _require_family_member(int(user_id), family)
    query = _scope_query(owner, family)
    try:
        return query.get()
    except InvestmentScope.DoesNotExist:
        if demo_id is not None:
            raise DomainError("demo_scope_unavailable", "The requested demo portfolio is not available.")
        try:
            with transaction.atomic():
                return InvestmentScope.objects.create(owner_user_id=owner, family_id=family)
        except IntegrityError:
            return query.get()

def _require_family_member(user_id, family_id, *, lock=False):
    if {"families", "family_members"}.difference(connection.introspection.table_names()):
        raise DomainError("forbidden", "Family membership cannot be verified.")
    with connection.cursor() as cursor:
        cursor.execute("SELECT f.owner_user_id FROM family_members fm JOIN families f ON f.id=fm.family_id WHERE fm.family_id=%s AND fm.user_id=%s AND fm.status='active' AND fm.left_at IS NULL AND fm.removed_at IS NULL AND f.status='active' LIMIT 1" + (" FOR UPDATE OF fm,f" if lock else ""), [family_id, int(user_id)])
        member = cursor.fetchone()
        if member is None:
            raise DomainError("forbidden", "The user is not an active family member.")
        return int(member[0])

def _assert_access(scope, user_id, family_id=None, *, write=False):
    demo_id = selected_scope_id(user_id, family_id)
    if scope.is_demo != (demo_id is not None) or (demo_id is not None and scope.pk != demo_id):
        raise DomainError("forbidden", "Investment scope is not accessible.")
    if scope.family_id is None and (scope.owner_user_id != int(user_id) or family_id is not None): raise DomainError("forbidden", "Investment scope is not accessible.")
    if scope.family_id is not None and (family_id is None or int(family_id) != scope.family_id): raise DomainError("forbidden", "Investment family scope is not accessible.")
    if scope.family_id is not None:
        _require_family_member(user_id, scope.family_id, lock=write)

def _digest(command): return hashlib.sha256(json.dumps(command, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()).hexdigest()

def _can_manage_record(scope, owner_user_id, user_id):
    # Match history's owner-role/author fallback; events have no separate author field.
    if int(owner_user_id or 0) == int(user_id):
        return True
    if scope.family_id is None:
        return False
    with connection.cursor() as cursor:
        cursor.execute("SELECT role FROM family_members WHERE family_id=%s AND user_id=%s AND status='active' AND left_at IS NULL AND removed_at IS NULL", [scope.family_id, int(user_id)])
        member = cursor.fetchone()
    return member is not None and str(member[0] or "member").lower() == "owner"

def _required(data, field):
    if not isinstance(data.get(field), str) or not data[field].strip(): raise DomainError("invalid_command", f"{field} is required.", field=field)

def _json_event(event):
    row = dict(event.payload); row.update(id=str(event.id), kind=event.kind, account_id=str(event.account_id), trade_date=event.trade_date.isoformat(), owner_user_id=getattr(event, "owner_user_id", None))
    if event.sequence is not None: row["sequence"] = event.sequence
    row["revision"] = event.revision
    return row

def _opening_cash_events(scope, *, as_of=None, extra_accounts=(), excluded_accounts=()):
    rows = []
    # Archive is presentation/lifecycle metadata, not deletion of cash history.
    for account in list(scope.accounts.filter(voided_at__isnull=True).exclude(pk__in=excluded_accounts).order_by("id")) + sorted(extra_accounts, key=lambda row: str(row.pk)):
        for index, opening in enumerate(account.opening_cash or []):
            if not isinstance(opening, dict) or not opening.get("currency") or opening.get("amount") is None:
                raise DomainError("invalid_opening_cash", "Each opening cash row needs currency and amount.")
            day = opening.get("date") or account.created_at.date().isoformat()
            if as_of is not None and iso_date(day, "opening_cash.date") > as_of:
                continue
            rows.append({
                "id": f"opening-cash:{account.id}:{index}", "account_id": str(account.id),
                "kind": "opening_cash", "trade_date": day, "sequence": opening.get("sequence", index),
                "currency": opening["currency"], "amount": opening["amount"],
                "owner_user_id": account.owner_user_id,
            })
    return rows


def _replay(scope, *, event_rows=None, extra_rates=(), as_of=None, extra_accounts=(), excluded_accounts=(), excluded_batches=(), include_audit=True, audit_event_ids=None, cash_event_ids=None):
    if event_rows is None:
        query = scope.events.filter(deleted_at__isnull=True).order_by("trade_date", "sequence", "created_at", "id")
        if include_audit:
            event_rows = [_json_event(event) for event in query]
        else:
            # Read current authoritative columns, using the same normalizer and
            # ordering, without allocating one Django model per historical row.
            fields = ("id", "kind", "account_id", "trade_date", "owner_user_id", "sequence", "revision", "payload")
            event_rows = [_json_event(SimpleNamespace(**row)) for row in query.values(*fields)]
    if as_of is not None:
        event_rows = [row for row in event_rows if iso_date(row["trade_date"], "trade_date") <= as_of]
    rates = {}
    for row in event_rows:
        for snap in row.get("rate_snapshots", []):
            if isinstance(snap, dict) and snap.get("requested_date") and snap.get("currency"):
                rates[f"{snap['requested_date']}|{snap['currency']}"] = snap
    modes = {str(account_id): "partial" if mode == "incomplete" else mode
             for account_id, mode in scope.accounts.filter(voided_at__isnull=True).exclude(pk__in=excluded_accounts).values_list("id", "cash_mode")}
    modes.update({str(row.pk): "partial" if row.cash_mode == "incomplete" else row.cash_mode for row in extra_accounts})
    for batch in scope.import_batches.filter(status="committed").exclude(pk__in=excluded_batches).order_by("created_at", "id"):
        for snap in batch.rates or []:
            if isinstance(snap, dict) and snap.get("requested_date") and snap.get("currency"):
                rates[f"{snap['requested_date']}|{snap['currency']}"] = snap
    for snap in extra_rates:
        if isinstance(snap, dict) and snap.get("requested_date") and snap.get("currency"):
            rates[f"{snap['requested_date']}|{snap['currency']}"] = snap
    return replay(_opening_cash_events(scope, as_of=as_of, extra_accounts=extra_accounts, excluded_accounts=excluded_accounts) + list(event_rows), rates, cash_modes=modes, include_audit=include_audit, audit_event_ids=audit_event_ids, cash_event_ids=cash_event_ids)

def _validate_command(scope, command, user_id, *, resources=None):
    def account(identifier):
        if resources is not None:
            row = resources["accounts"].get(identifier)
            return row if row is not None and row.archived_at is None else None
        return InvestmentAccount.objects.filter(scope=scope, pk=identifier, archived_at__isnull=True, voided_at__isnull=True).first()

    def instrument(identifier):
        if resources is not None:
            return identifier in resources["instruments"]
        return Instrument.objects.filter(scope=scope, pk=identifier, voided_at__isnull=True).exists()
    if not isinstance(command, dict) or command.get("action") not in _ACTIONS or not isinstance(command.get("data"), dict): raise DomainError("invalid_command", "A command action and data object are required.")
    action, data = command["action"], command["data"]
    if real_selected() and action == 'profile':
        raise DomainError('tax_coming_soon', 'Tax profiles are unavailable.')
    from .inline_purchase import validate_private_fields
    validate_private_fields(scope, command)
    if scope.is_demo and (action in {"legacy_link", "profile"} or data.get("linked_account_id") is not None or data.get("source_account_id") is not None):
        raise DomainError("demo_no_primary_accounts", "Demo operations cannot use real accounts or tax profiles.")
    if "append_in_day" in command and (command["append_in_day"] is not True or action != "event" or data.get("kind") not in {"buy", "sell", "deposit"} or command.get("event_id") or command.get("delete")):
        raise DomainError("invalid_append_in_day", "Append ordering is only available for a new buy, sell or deposit.", field="append_in_day")
    if action == "account":
        _required(data, "name")
        if data.get("cash_mode", "incomplete") not in {"complete", "incomplete"}: raise DomainError("invalid_cash_mode", "Cash mode must be complete or incomplete.")
        if "opening_cash" in data and not isinstance(data["opening_cash"], list): raise DomainError("invalid_opening_cash", "opening_cash must be a list.")
        linked_id = data.get("linked_account_id")
        if linked_id is not None:
            source = _validate_linked_account(user_id, scope.family_id, linked_id)
            if real_selected():
                _check_legacy_link(source, required=False)
    elif action == "instrument": _required(data, "name"); _required(data, "asset_type")
    elif action == "profile":
        if data.get("tax_year") is not None and (type(data["tax_year"]) is not int or not 1900 <= data["tax_year"] <= 2200): raise DomainError("invalid_profile", "tax_year is invalid.")
        if not isinstance(data.get("fields", {}), dict): raise DomainError("invalid_profile", "fields must be an object.")
    elif action == "import":
        if not isinstance(data.get("package"), dict): raise DomainError("invalid_import", "package is required.")
        if not isinstance(data.get("mapping", {}), dict): raise DomainError("invalid_import", "mapping must be an object.")
    elif action == "import_undo":
        _required(data, "batch_id")
        from .import_undo import get_batch
        get_batch(scope, data["batch_id"], user_id, _can_manage_record)
    elif action == "price":
        if not instrument(data.get("instrument_id")): raise DomainError("forbidden", "Instrument is not in this investment scope.")
        _required(data, "currency"); decimal_value(data.get("price"), "price", positive=True); iso_date(data.get("date"), "date")
    elif action in {"archive", "legacy_link"}:
        target = InvestmentAccount.objects.filter(scope=scope, pk=data.get("account_id"), voided_at__isnull=True).first()
        if target is None: raise DomainError("not_found", "Investment account not found.")
        if not _can_manage_record(scope, target.owner_user_id, user_id):
            raise DomainError("forbidden", "This investment account cannot be changed by this actor.")
        if action == "legacy_link" and data.get("linked_account_id") is not None:
            source = _validate_linked_account(user_id, scope.family_id, data["linked_account_id"])
            if real_selected():
                _check_legacy_link(source, required=True)
    else:
        broker = account(data.get("account_id"))
        if broker is None: raise DomainError("forbidden", "Account is not in this investment scope.")
        if command.get("event_id"):
            existing = scope.events.filter(pk=command["event_id"]).first()
            if existing is None or not _can_manage_record(scope, existing.owner_user_id, user_id):
                raise DomainError("forbidden", "This investment event cannot be changed by this actor.")
            if broker.owner_user_id != existing.owner_user_id:
                raise DomainError("invalid_owner_change", "Changing a broker cannot reassign the event's physical owner.", field="account_id")
        if data.get("kind") not in _EVENT_KINDS: raise DomainError("unsupported_event", "Unsupported event kind.")
        if data["kind"] in {"position_transfer", "cash_transfer"}:
            destination = account(data.get("destination_account_id"))
            if destination is None:
                raise DomainError("forbidden", "Transfer destination is not in this investment scope.")
            if broker.owner_user_id <= 0 or destination.owner_user_id <= 0:
                raise DomainError("ownership_review_required", "Resolve transfer ownership before recording it.")
            if broker.owner_user_id != destination.owner_user_id:
                raise DomainError("invalid_transfer", "An own-account transfer cannot change its physical owner.")
            if not _can_manage_record(scope, broker.owner_user_id, user_id) or not _can_manage_record(scope, destination.owner_user_id, user_id):
                raise DomainError("forbidden", "This actor cannot manage both transfer accounts.")
            data["owner_id"] = broker.owner_user_id
            data["destination_owner_id"] = destination.owner_user_id
        iso_date(data.get("trade_date"), "trade_date")
        if data["kind"] in {"buy", "sell", "opening_position", "position_transfer", "split", "reverse_split", "dividend", "dividend_correction"}:
            if data.get('new_instrument') and (scope.is_demo or real_selected()):
                pass  # Resolved only inside the commit transaction.
            elif not data.get("instrument_id") and data.get("binance_symbol"):
                try:
                    from .binance import resolve_symbol
                    data["_binance_listing"] = resolve_symbol(data["binance_symbol"])
                except ValueError as exc:
                    raise DomainError("invalid_binance_symbol", "Choose a listed Binance Spot symbol.", field="binance_symbol") from exc
            elif not instrument(data.get("instrument_id")):
                raise DomainError("forbidden", "Instrument is not in this investment scope.")
        if data["kind"] == "dividend_correction":
            original_id = data.get("original_event_id")
            original = scope.events.filter(pk=original_id, deleted_at__isnull=True).first()
            if original is None or original.kind != "dividend":
                raise DomainError("invalid_original_event", "Dividend correction must reference an existing dividend.", field="original_event_id")
            if original.owner_user_id != broker.owner_user_id or str(original.account_id) != str(broker.pk) or str(original.payload.get("instrument_id")) != str(data.get("instrument_id")):
                raise DomainError("invalid_original_event", "Dividend correction must stay with the same owner, account, and instrument.", field="original_event_id")
        if data.get("sequence") is not None and (type(data["sequence"]) is not int or data["sequence"] < 0): raise DomainError("invalid_sequence", "Sequence must be a nonnegative integer.")
        if data["kind"] in {"deposit", "withdrawal"} and not command.get("delete"):
            selected = funding_source_id(data, broker.linked_account_id)
            source = _validate_linked_account(user_id, scope.family_id, selected) if selected is not None else None
            if source is not None:
                if data.get("source_currency") is not None and data["source_currency"] != source.currency:
                    raise DomainError("source_currency_mismatch", "Source currency must match the selected account.")
                data["source_currency"] = source.currency
            data["source_account_id"] = selected

def _check_legacy_link(source, *, required):
    from .ledger import LEGACY_ACCOUNT_TYPES
    if source.account_type not in LEGACY_ACCOUNT_TYPES:
        if required:
            raise DomainError("invalid_linked_account", "Select a manual investment account.")
        return  # Ordinary funding accounts can be used for multiple brokers.
    if InvestmentAccount.objects.filter(scope__is_demo=False, linked_account_id=source.id,
                                        voided_at__isnull=True).exists():
        raise DomainError("invalid_linked_account", "This manual investment account is already linked.")


def _validate_linked_account(user_id, family_id, linked_account_id):
    from accounts.models import Account
    from django.core.exceptions import ValidationError
    valid_integer = type(linked_account_id) is int and linked_account_id > 0
    valid_string = (isinstance(linked_account_id, str) and linked_account_id.isascii()
                    and linked_account_id.isdigit() and not linked_account_id.startswith("0"))
    if not (valid_integer or valid_string):
        raise DomainError("invalid_linked_account", "Select a valid source account.", field="linked_account_id")
    try:
        Account._meta.pk.clean(linked_account_id, None)
    except ValidationError as error:
        raise DomainError("invalid_linked_account", "Source account identifier is out of range.", field="linked_account_id") from error
    qs = Account.objects.filter(pk=linked_account_id, is_active=True, account_type__isnull=False)
    qs = qs.filter(family_id=family_id) if family_id is not None else qs.filter(tg_user_id=int(user_id), family_id__isnull=True)
    source = qs.only("id", "currency", "account_type").first()
    if source is None:
        raise DomainError("forbidden", "Linked ledger account is not visible to this actor and scope.")
    return source

def state(user_id, *, family_id=None, cached=False):
    scope = _scope(user_id, family_id); _assert_access(scope, user_id, family_id)
    if cached:
        from .snapshots import cached_projection
        result = cached_projection(scope, user_id, family_id, lambda: _state(scope, user_id, family_id))
    else:
        result = _state(scope, user_id, family_id)
    from .import_undo import summaries
    return {**result, "import_batches": summaries(scope, user_id, _can_manage_record)}


def market_valuations(projection):
    """Overlay quotes on a read-only projection, copying only rows this overlay edits."""
    from .binance import ticker
    from miniapp.models import YahooQuoteCache
    from miniapp.yahoo_quotes import get_cached_quote
    # The HTTP caller serializes the result, never mutating borrowed ledger rows.
    # Copy valuation rows, which are edited below, but do not clone the full audit.
    result = {**projection, "valuations": deepcopy(projection.get("valuations", []))}
    instruments = {str(row["id"]): row for row in result.get("instruments", [])}
    selections = []
    sources = {}
    for value in result.get("valuations", []):
        instrument = instruments.get(str(value["instrument_id"]), {})
        listings = instrument.get("listings", [])
        listing = next((row for row in listings
                        if isinstance(row, dict) and str(row.get("exchange", "")).lower() in {"binance", "yahoo"}
                        and row.get("currency") == value["currency"] and row.get("ticker")), None) if isinstance(listings, list) else None
        if listing is None:
            selections.append(None)
            continue
        key = (str(listing["exchange"]).lower(), listing["ticker"])
        selections.append(key)
        # One public symbol may appear in several accounts; the shortest
        # applicable quote freshness wins, independent of position order.
        sources[key] = sources.get(key, False) or instrument.get("asset_type") == "crypto"

    def fetch_quote(key, crypto):
        provider, symbol = key
        close_old_connections()
        try:
            try:
                if provider == "yahoo":
                    kwargs = {"cache_model": YahooQuoteCache}
                    if crypto:
                        kwargs["ttl"] = timedelta(minutes=5)
                    fetched = get_cached_quote(symbol, **kwargs)
                    quote = {"price": fetched.price, "quote_asset": fetched.currency,
                             "as_of": fetched.as_of.isoformat(), "stale": fetched.stale}
                else:
                    quote = ticker(symbol)
            except (ValueError, OSError):
                quote = None
            return key, quote
        finally:
            # Django connections are thread-local; do not strand one when this
            # short-lived request pool shuts down, or close the caller's DB.
            connections.close_all()

    quotes = {}
    if sources:
        tasks = [(copy_context(), key, crypto) for key, crypto in sources.items()]
        with ThreadPoolExecutor(max_workers=min(4, len(tasks))) as pool:
            for key, quote in pool.map(lambda task: task[0].run(fetch_quote, task[1], task[2]), tasks):
                quotes[key] = quote
    for value, key in zip(result.get("valuations", []), selections, strict=True):
        if key is None:
            continue
        provider, symbol = key
        quote = quotes[key]
        if quote is None or quote.get("quote_asset") != value["currency"]:
            value["valuation_status"] = "missing" if value.get("market_value") is None else "stale"
            value["quote_status"] = "unavailable"
            continue
        price = decimal_value(quote["price"], "price", positive=True)
        with localcontext() as context:
            context.prec = PRECISION
            market_value = decimal_value(value["quantity"], "quantity") * price
        value.update(price=format(price, "f"), market_value=format(market_value, "f"),
                     valuation_source=provider, valuation_date=quote["as_of"][:10],
                     quote_as_of=quote["as_of"], quote_status="stale" if quote.get("stale") else "available",
                     valuation_status="stale" if quote.get("stale") else "current")
    from .portfolio_usd import usd_overlay
    result = usd_overlay(result)
    from .portfolio_history import historical_portfolio, preview_two_year_history
    from django.core.cache import cache
    history_accounts = result.get('accounts', []) + result.pop('archived_accounts', [])
    today = timezone.localdate().isoformat()
    history_key = ('investments:portfolio-history:v5-preview-2y:' if preview_two_year_history()
                   else 'investments:portfolio-history:v4-verified-units:') + _digest({
        'events': result.get('events', []), 'accounts': history_accounts,
        'instruments': result.get('instruments', []), 'rates': result.get('rates', {}),
        'date': today})
    history = cache.get(history_key)
    if history is None:
        history = historical_portfolio({**result, 'accounts': history_accounts}, today=today)
        # A refresh denied by the shared provider guard is temporary. Keep a
        # short cache for degraded results rather than freezing missing prices.
        cache.set(history_key, history, 30 if history.get('gaps') else 4 * 60 * 60)
    result['portfolio_history'] = history
    from .portfolio_history import intraday_portfolio
    result['portfolio_intraday'] = intraday_portfolio({**result, 'accounts': history_accounts})
    from .dashboard_periods import dashboard_periods
    result['dashboard_periods'] = dashboard_periods(result, today, private_dates=capital_selected())
    from .asset_history import asset_price_histories
    result['asset_price_histories'] = asset_price_histories(result)
    from .chart_trades import chart_trades
    result['chart_trades'] = chart_trades(result)
    return result


def _state(scope, user_id, family_id):
    all_accounts = list(scope.accounts.filter(voided_at__isnull=True).order_by("created_at", "id"))
    accounts = [row for row in all_accounts if row.archived_at is None]
    archived_accounts = [{"id": str(row.id), "cash_mode": row.cash_mode, "opening_cash": row.opening_cash}
                         for row in all_accounts if row.archived_at is not None]
    instruments = list(scope.instruments.filter(voided_at__isnull=True).order_by("name", "id")); events = list(scope.events.filter(deleted_at__isnull=True).order_by("trade_date", "sequence", "created_at", "id")); prices = list(scope.prices.filter(voided_at__isnull=True).order_by("price_date", "created_at", "id"))
    replayed = _replay(scope, event_rows=[_json_event(e) for e in events]) if events or any(a.opening_cash for a in all_accounts) else {"positions": [], "cash": {}, "warnings": [], "events": {}}
    profile = scope.profiles.filter(owner_user_id=int(user_id)).first()
    rates = {snap["requested_date"] + "|" + snap["currency"]: snap for e in events for snap in e.payload.get("rate_snapshots", []) if isinstance(snap, dict) and snap.get("requested_date") and snap.get("currency")}
    for batch in scope.import_batches.filter(status="committed").order_by("created_at", "id"):
        for snap in batch.rates or []:
            if isinstance(snap, dict) and snap.get("requested_date") and snap.get("currency"):
                rates[snap["requested_date"] + "|" + snap["currency"]] = snap
    price_map = {}
    for p in prices:
        key = (str(p.instrument_id), p.currency)
        if key not in price_map or p.price_date >= price_map[key].price_date: price_map[key] = p
    valuations = []
    for position in replayed.get("positions", []):
        p = price_map.get((str(position["instrument_id"]), position["currency"]))
        with localcontext() as ctx:
            ctx.prec = PRECISION
            value = None if p is None else decimal_value(position["quantity"], "quantity") * p.price
        valuations.append({**position, "price": None if p is None else p.price, "market_value": value, "valuation_date": None if p is None else p.price_date.isoformat(), "valuation_source": None if p is None else p.source, "valuation_status": "missing" if p is None else "stale" if p.price_date < date.today() else "current"})
    return wire({"archived_accounts": archived_accounts, "revision": scope.revision, "profiles": ([{"tax_year": profile.tax_year, "residency": profile.residency, "fullness": profile.fullness, "fields": profile.fields, "revision": profile.revision}] if profile else []), "ledger_accounts": available_ledger_accounts(user_id, family_id), "legacy_accounts": legacy_investment_accounts(user_id, family_id), "accounts": [{"id": str(a.id), "name": a.name, "broker": a.broker, "owner_user_id": a.owner_user_id, "family_id": a.family_id, "cash_mode": a.cash_mode, "opening_cash": a.opening_cash} for a in accounts], "instruments": [{"id": str(i.id), "name": i.name, "asset_type": i.asset_type, "isin": i.isin, "listings": i.listings, "tax_classification": i.tax_classification, "domicile": i.domicile, "owner_user_id": i.owner_user_id, "family_id": i.family_id} for i in instruments], "events": [_json_event(e) for e in events], "replay": replayed, "positions": replayed.get("positions", []), "valuations": valuations, "cash": replayed.get("cash", {}), "warnings": replayed.get("warnings", []), "prices": [{"instrument_id": str(p.instrument_id), "currency": p.currency, "price": p.price, "date": p.price_date.isoformat(), "source": p.source} for p in prices], "rates": rates})

def tax_state(user_id, *, family_id=None):
    """Return the actor's tax sources only: personal history plus owned family rows.

    Archived accounts remain sources; other family members' rows never enter the
    replay.  Revisions are returned per included scope for stale-input checks.
    """
    scopes = [_scope(user_id, None)]
    if family_id is not None:
        family_scope = _scope(user_id, family_id)
        if family_scope.pk != scopes[0].pk:
            scopes.append(family_scope)
    scope_ids = [scope.pk for scope in scopes]
    unavailable = InvestmentEvent.objects.filter(deleted_at__isnull=True).exclude(scope_id__in=scope_ids)
    if (unavailable.filter(owner_user_id=int(user_id)).exists()
            or unavailable.filter(account__owner_user_id=int(user_id)).exists()):
        raise DomainError("source_access_incomplete", "Частина власної історії недоступна. Узгодьте доступ або джерела перед податковим розрахунком.", field="source_revisions")
    rows, accounts, instruments, prices, revisions, rates = [], [], [], [], [], {}
    for scope in scopes:
        _assert_access(scope, user_id, scope.family_id)
        revisions.append({"scope": "family" if scope.family_id is not None else "personal", "family_id": scope.family_id, "revision": scope.revision})
        owned_accounts = list(scope.accounts.filter(owner_user_id=int(user_id), voided_at__isnull=True).order_by("created_at", "id"))
        account_ids = {str(a.id) for a in owned_accounts}
        history = scope.events.filter(deleted_at__isnull=True)
        unresolved_owner = (
            scope.accounts.filter(owner_user_id__lte=0, voided_at__isnull=True).exists()
            or (scope.family_id is None and scope.accounts.filter(voided_at__isnull=True).exclude(owner_user_id=int(user_id)).exists())
            or history.filter(owner_user_id__lte=0).exists()
            or history.filter(account_id__in=account_ids).exclude(owner_user_id=int(user_id)).exists()
            or history.filter(owner_user_id=int(user_id)).exclude(account_id__in=account_ids).exists()
        )
        if unresolved_owner:
            raise DomainError("ownership_review_required", "Підтвердьте невідому або суперечливу податкову власність перед розрахунком.", field="owner_user_id")
        owned_events = list(scope.events.filter(owner_user_id=int(user_id), account_id__in=account_ids, deleted_at__isnull=True).order_by("trade_date", "sequence", "created_at", "id"))
        instrument_ids = {event.payload["instrument_id"] for event in owned_events if event.payload.get("instrument_id")}
        accounts.extend({"id": str(a.id), "name": a.name, "owner_user_id": a.owner_user_id, "family_id": a.family_id, "cash_mode": a.cash_mode, "opening_cash": a.opening_cash} for a in owned_accounts)
        instruments.extend({"id": str(i.id), "name": i.name, "asset_type": i.asset_type, "isin": i.isin, "tax_classification": i.tax_classification, "domicile": i.domicile, "family_id": i.family_id} for i in scope.instruments.filter(pk__in=instrument_ids, voided_at__isnull=True))
        prices.extend({"instrument_id": str(p.instrument_id), "currency": p.currency, "price": p.price, "date": p.price_date.isoformat(), "source": p.source} for p in scope.prices.filter(owner_user_id=int(user_id), voided_at__isnull=True))
        for event in owned_events:
            rows.append(_json_event(event))
        for account in owned_accounts:
            for index, opening in enumerate(account.opening_cash or []):
                rows.append({"id": f"opening-cash:{account.id}:{index}", "account_id": str(account.id), "kind": "opening_cash", "trade_date": (opening.get("date") or opening.get("trade_date") or account.created_at.date().isoformat()), "sequence": opening.get("sequence", index), "currency": opening["currency"], "amount": opening["amount"], "owner_user_id": int(user_id)})
        for batch in scope.import_batches.filter(status="committed").order_by("created_at", "id"):
            for snap in batch.rates or []:
                if isinstance(snap, dict) and snap.get("requested_date") and snap.get("currency"):
                    rates[snap["requested_date"] + "|" + snap["currency"]] = snap
    frozen_values = {}
    for row in rows:
        snapshots = row.get("rate_snapshots")
        if snapshots is None:
            snapshots = []
        if not isinstance(snapshots, list):
            raise DomainError("invalid_rate_snapshot", "Historical FX snapshots need review.", field="rate_snapshots")
        for snap in snapshots:
            if (not isinstance(snap, dict) or not isinstance(snap.get("currency"), str) or not snap["currency"]
                    or not isinstance(snap.get("requested_date"), str) or not snap["requested_date"]):
                raise DomainError("invalid_rate_snapshot", "Historical FX snapshots need currency and requested date.", field="rate_snapshots")
            iso_date(snap["requested_date"], "rate_snapshots")
            key = f"{snap['requested_date']}|{snap['currency']}"
            value = snap.get("value", snap.get("rate"))
            if value is None:
                rates.setdefault(key, snap)
                continue
            value = decimal_value(value, "rate_snapshots", positive=True)
            if key in frozen_values and frozen_values[key] != value:
                raise DomainError("ambiguous_historical_fx", "Different frozen historical FX values need review.", field="rate_snapshots")
            frozen_values[key] = value
            rates[key] = snap
    modes = {str(a["id"]): ("partial" if a["cash_mode"] == "incomplete" else a["cash_mode"]) for a in accounts}
    replayed = replay(rows, rates, cash_modes=modes) if rows else {"positions": [], "lots": [], "cash": {}, "warnings": [], "events": {}}
    return wire({"revision": revisions[0]["revision"], "source_revisions": revisions, "profiles": [], "accounts": accounts, "instruments": instruments, "events": rows, "replay": replayed, "positions": replayed.get("positions", []), "cash": replayed.get("cash", {}), "warnings": replayed.get("warnings", []), "prices": prices, "rates": rates})

def _plan_import(scope, package, user_id):
    from .exchange import _validate_sections
    from .import_resources import plan_resources
    if package.get("scope") not in (None, "personal", "family"):
        raise DomainError("invalid_import", "Package scope is invalid.")
    _validate_sections({key: value for key, value in package.items() if key != "scope"})
    resources = plan_resources(scope, package, user_id, lambda command: _validate_command(scope, command, user_id))
    imported_by_id = {row.get("id"): row for row in package.get("events", []) if isinstance(row, dict)}
    imported_by_external = {row.get("external_id"): row for row in package.get("events", []) if isinstance(row, dict) and row.get("external_id")}
    for event in package.get("events", []):
        if event.get("kind") != "dividend_correction":
            continue
        original = imported_by_id.get(event.get("original_event_id")) or imported_by_external.get(event.get("original_event_id"))
        if original is None or original.get("kind") != "dividend" or original.get("account_id") != event.get("account_id") or original.get("instrument_id") != event.get("instrument_id"):
            raise DomainError("invalid_original_event", "Dividend correction must stay with the same owner, account, and instrument.", field="original_event_id")
    for event in package.get("events", []):
        if event.get("kind") == "dividend_correction":
            continue
        _validate_command(scope, {"action": "event", "data": event}, user_id, resources=resources)
    for price in package.get("prices", []):
        _validate_command(scope, {"action": "price", "data": price}, user_id, resources=resources)
    return resources


def prepare(user_id, payload, *, family_id=None, compact=False):
    command = deepcopy(payload)
    if isinstance(command, dict) and command.get("action") == "event_delete":
        command = {**command, "action": "event", "delete": True}
    scope = _scope(user_id, family_id); _assert_access(scope, user_id, family_id)
    if isinstance(command, dict) and command.get("action") == "event" and isinstance(command.get("data"), dict) and not command["data"].get("instrument_id") and command["data"].get("binance_symbol"):
        from .binance import resolve_symbol
        try:
            listing = resolve_symbol(command["data"]["binance_symbol"])
            if command['data'].get('currency') != listing['quote_asset']:
                raise DomainError('quote_currency_mismatch', 'Trade currency must match the selected Binance pair.', field='currency')
            existing = scope.instruments.filter(name=listing['base_asset'], asset_type='crypto', voided_at__isnull=True).first()
            if existing is not None:
                command['data']['instrument_id'] = str(existing.pk)
        except ValueError as exc:
            raise DomainError("invalid_binance_symbol", "Choose a listed Binance Spot symbol.", field="binance_symbol") from exc
    _validate_command(scope, command, user_id)
    compact_event = compact and command["action"] == "event" and not command.get("delete")
    if compact_event:
        fields = ("id", "kind", "account_id", "trade_date", "owner_user_id", "sequence", "revision", "payload")
        preview = {"events": [_json_event(SimpleNamespace(**row)) for row in
            scope.events.filter(deleted_at__isnull=True).order_by("trade_date", "sequence", "created_at", "id").values(*fields)]}
    else:
        preview = state(user_id, family_id=family_id)
    if command["action"] == "event" and not command.get("delete"):
        if command.get("append_in_day"):
            day = command["data"]["trade_date"]
            # Allocate only this new row; never infer missing historical order.
            sequences = [row.get("sequence") for row in preview["events"] + _opening_cash_events(scope)
                         if row["trade_date"] == day and row.get("sequence") is not None]
            sequences.extend(fee["sequence"] for row in preview["events"] for fee in row.get("fees", [])
                             if isinstance(fee, dict) and fee.get("paid_date", row["trade_date"]) == day
                             and type(fee.get("sequence")) is int and fee["sequence"] >= 0)
            command["data"]["sequence"] = max(sequences, default=-1) + 1
        event = dict(command["data"]); event.update(id=str(command.get("event_id", "preview")), account_id=str(event["account_id"]), kind=event["kind"], trade_date=event["trade_date"])
        if event.get('new_instrument'):
            from .inline_purchase import existing_instrument
            existing = existing_instrument(scope, event['new_instrument'])
            event['instrument_id'] = str(existing.pk) if existing else 'inline:preview'
        if not event.get('instrument_id') and event.get('_binance_listing'):
            event['instrument_id'] = 'binance:' + event['_binance_listing']['base_asset']
        existing_id = str(command.get("event_id", ""))
        base_events = [row for row in preview["events"] if str(row.get("id")) != existing_id]
        replayed = _replay(scope, event_rows=base_events + [event], include_audit=not compact_event,
            audit_event_ids=(event["id"],) if compact_event else None,
            cash_event_ids=(event["id"],) if command.get("append_in_day") else None)
        if compact_event:
            # Keep this operation's formulas and funding amounts for confirmation,
            # not the entire history. Validation still replays every source row.
            preview = {}
        preview = {**preview, "replay": replayed, "positions": replayed.get("positions", []), "cash": replayed.get("cash", {}), "warnings": replayed.get("warnings", [])}
    elif command["action"] == "import":
        package = command["data"]["package"]
        resources = _plan_import(scope, package, user_id)
        existing_by_external = {}
        for row in preview["events"]:
            index_import_event(existing_by_external, row)
        proposed = []
        for row in sorted(package.get("events", []), key=lambda item: item.get("kind") == "dividend_correction"):
            event = dict(row, id=row.get("id") or import_identity(row))
            if event.get("kind") == "dividend_correction":
                linked = existing_by_external.get((event["account_id"], event.get("original_event_id")))
                if linked is None:
                    raise DomainError("invalid_original_event", "Dividend correction references an unknown imported dividend.", field="original_event_id")
                event["original_event_id"] = linked["id"]
            if identical_import(existing_by_external, event):
                current = existing_by_external.get((event["account_id"], import_identity(event))) or existing_by_external[(event["account_id"], event["id"])]
                index_import_event(existing_by_external, current, source_id=row.get("id"))
                continue
            proposed.append(event)
            index_import_event(existing_by_external, event)
        replayed = _replay(scope, event_rows=preview["events"] + proposed,
                           extra_rates=package.get("rates", []), extra_accounts=resources["new_accounts"])
        preview = {**preview, "proposed_events": proposed, "proposed_rates": package.get("rates", []), "replay": replayed, "positions": replayed.get("positions", []), "cash": replayed.get("cash", {}), "warnings": replayed.get("warnings", [])}
    elif command["action"] == "import_undo":
        from .import_undo import plan
        batch, _ = plan(scope, command["data"]["batch_id"], user_id, _can_manage_record)
        remaining = [row for row in preview["events"] if row["id"] not in batch.effects["events"]]
        replayed = _replay(scope, event_rows=remaining, excluded_accounts=batch.effects["created_accounts"], excluded_batches=[batch.pk])
        preview = {**preview, "replay": replayed, "positions": replayed.get("positions", []), "cash": replayed.get("cash", {}),
            "warnings": replayed.get("warnings", []), "import_undo": {"batch_id": str(batch.pk),
            "event_count": len(batch.row_ids), "preserved_artifact_ids": [str(pk) for pk in scope.artifacts.values_list("pk", flat=True)],
            "audit_retained": True, "rates_retained": True}}
    return {"command": command, "scope_id": str(scope.pk), "revision": scope.revision, "preview": preview}

def commit(user_id, draft, *, idempotency_key=None, key=None, expected_revision=None, family_id=None, expected_scope_id=None, expected_actor_created_at=None, compact=False):
    if isinstance(draft, dict) and "command" in draft:
        command = draft["command"]
        expected_scope_id = draft.get("scope_id", expected_scope_id)
        if expected_revision is None: expected_revision = draft.get("revision")
    else: command = draft
    command = deepcopy(command)
    if isinstance(command, dict) and command.get("action") == "event_delete": command = {**command, "action": "event", "delete": True}
    if idempotency_key is None: idempotency_key = key
    if expected_revision is None and isinstance(command, dict): expected_revision = command.get("expected_revision")
    if expected_revision is None: raise DomainError("invalid_revision", "expected_revision is required.")
    key = idempotency_key
    if not key: raise DomainError("missing_idempotency_key", "A commit key is required.")
    return _commit_atomic(user_id, command, key=key, expected_revision=expected_revision, family_id=family_id, expected_scope_id=expected_scope_id, expected_actor_created_at=expected_actor_created_at, compact=compact)

def _commit_atomic(user_id, command, *, key, expected_revision, family_id=None, expected_scope_id=None, expected_actor_created_at=None, compact=False):
    if not isinstance(key, str) or not key: raise DomainError("missing_idempotency_key", "A commit key is required.")
    try: expected_revision = int(expected_revision)
    except (TypeError, ValueError): raise DomainError("invalid_revision", "expected_revision must be an integer.")
    with transaction.atomic():
        if expected_actor_created_at is not None:
            # Match confirmed user erasure's lock order: identity, then namespace.
            from users.models import TelegramUser
            identity = TelegramUser.objects.select_for_update().filter(pk=int(user_id)).first()
            created_at = identity.created_at.isoformat() if identity is not None and identity.created_at is not None else None
            if not isinstance(expected_actor_created_at, str) or created_at != expected_actor_created_at:
                raise DomainError("identity_changed", "Account identity changed. Create a new preview.")
        scope = _scope_query(user_id, family_id).select_for_update().first() or _scope(user_id, family_id)
        _assert_access(scope, user_id, family_id, write=True)
        digest = _digest(command)
        if expected_scope_id is not None and str(scope.pk) != str(expected_scope_id):
            raise DomainError("scope_changed", "Your financial space was recreated. Create a new preview.")
        receipt = IdempotencyReceipt.objects.filter(scope=scope, actor_user_id=int(user_id), key=key).first()
        if receipt:
            if receipt.digest != digest: raise DomainError("idempotency_conflict", "The key was used with a different command.")
            return receipt.result
        if expected_revision != scope.revision: raise DomainError("revision_conflict", "Investment state has changed.")
        action, data = command["action"], command["data"]
        if action == 'event' and isinstance(data, dict) and 'new_instrument' in data:
            _validate_command(scope, command, user_id)
            from .inline_purchase import existing_instrument
            spec = data['new_instrument']
            instrument_obj = existing_instrument(scope, spec)
            if instrument_obj is None:
                instrument_obj = Instrument.objects.create(scope=scope, owner_user_id=int(user_id), family_id=scope.family_id,
                    name=spec['name'], asset_type=spec['asset_type'], isin=spec.get('isin', ''),
                    listings=[{k: spec.get(k, '') for k in ('ticker', 'currency', 'exchange')}])
            data['instrument_id'] = str(instrument_obj.pk)
            data.pop('new_instrument')
        if action == "event" and not command.get("delete") and isinstance(data, dict) and not data.get("instrument_id") and data.get("binance_symbol"):
            from .binance import resolve_symbol
            try:
                listing = resolve_symbol(data["binance_symbol"])
            except ValueError as exc:
                raise DomainError("invalid_binance_symbol", "Choose a listed Binance Spot symbol.", field="binance_symbol") from exc
            instrument_obj = scope.instruments.filter(name=listing["base_asset"], asset_type='crypto', voided_at__isnull=True).first()
            if instrument_obj is None:
                instrument_obj = Instrument.objects.create(scope=scope, owner_user_id=int(user_id), family_id=scope.family_id, name=listing["base_asset"], asset_type="crypto", listings=[{'ticker': listing['symbol'], 'currency': listing['quote_asset'], 'exchange': 'Binance'}])
            elif listing["symbol"] not in [row.get('ticker') if isinstance(row, dict) else row for row in (instrument_obj.listings or [])]:
                instrument_obj.listings = [*(instrument_obj.listings or []), {'ticker': listing['symbol'], 'currency': listing['quote_asset'], 'exchange': 'Binance'}]
                instrument_obj.save(update_fields=["listings"])
            data["instrument_id"] = str(instrument_obj.pk)
            data.pop("_binance_listing", None)
        _validate_command(scope, command, user_id); action, data = command["action"], command["data"]
        if action == "account":
            broker_name = str(data.get("broker", "")).strip()
            if broker_name.casefold() == "binance" and InvestmentAccount.objects.filter(
                scope=scope, broker__iexact="Binance", archived_at__isnull=True
            ).exists():
                raise DomainError("duplicate_binance_account", "This investment space already has a Binance account.")
            InvestmentAccount.objects.create(scope=scope, owner_user_id=int(user_id), family_id=scope.family_id, name=data["name"].strip(), broker=broker_name, cash_mode=data.get("cash_mode", "incomplete"), linked_account_id=data.get("linked_account_id"), opening_cash=data.get("opening_cash", []))
        elif action == "instrument": Instrument.objects.create(scope=scope, owner_user_id=int(user_id), family_id=scope.family_id, name=data["name"].strip(), asset_type=data["asset_type"], isin=data.get("isin", ""), listings=data.get("listings", []), tax_classification=data.get("tax_classification", ""), domicile=data.get("domicile", ""))
        elif action == "price": PriceSnapshot.objects.create(scope=scope, instrument_id=data["instrument_id"], owner_user_id=int(user_id), family_id=scope.family_id, currency=data["currency"], price=Decimal(data["price"]), price_date=date.fromisoformat(data["date"]), source=data.get("source", "manual"))
        elif action == "import_undo":
            from .import_undo import apply
            apply(scope, data["batch_id"], user_id, _can_manage_record)
        elif action == "profile":
            profile, _ = InvestmentProfile.objects.select_for_update().get_or_create(scope=scope, owner_user_id=int(user_id))
            profile.tax_year = data.get("tax_year"); profile.residency = data.get("residency", ""); profile.fullness = data.get("fullness", ""); profile.fields = data.get("fields", {}); profile.revision += 1; profile.save()
        elif action == "import":
            package = data["package"]; used_ids = []; new_prices = []; used_prices = []
            resources = _plan_import(scope, package, user_id)
            for resource in resources["new_accounts"] + resources["new_instruments"]:
                resource.save(force_insert=True)
            if package.get("scope") not in (None, "personal", "family"): raise DomainError("invalid_import", "Package scope is invalid.")
            mapping = data.get("mapping", {})
            account_map, instrument_map = mapping.get("accounts", {}), mapping.get("instruments", {})
            accounts_by_id = {str(a.id): a for a in scope.accounts.filter(voided_at__isnull=True)}; instruments_by_id = {str(i.id): i for i in scope.instruments.filter(voided_at__isnull=True)}
            imported = package.get("events", [])
            if not isinstance(imported, list): raise DomainError("invalid_import", "events must be a list.")
            ids = []
            existing_by_external = {}
            for saved_event in scope.events.filter(deleted_at__isnull=True):
                index_import_event(existing_by_external, _json_event(saved_event))
            for row in sorted(imported, key=lambda item: item.get("kind") == "dividend_correction"):
                if not isinstance(row, dict): raise DomainError("invalid_import", "Each imported event must be an object.")
                account_id = str(account_map.get(str(row.get("account_id")), row.get("account_id")))
                instrument_id = row.get("instrument_id")
                if instrument_id is not None: instrument_id = str(instrument_map.get(str(instrument_id), instrument_id))
                if account_id not in accounts_by_id: raise DomainError("invalid_import_mapping", "Imported account is not in this scope.")
                if instrument_id is not None and instrument_id not in instruments_by_id: raise DomainError("invalid_import_mapping", "Imported instrument is not in this scope.")
                event = {**row, "account_id": account_id, **({"instrument_id": instrument_id} if instrument_id is not None else {})}
                if event.get("kind") == "dividend_correction":
                    source_original = event.get("original_event_id")
                    linked = existing_by_external.get((account_id, source_original))
                    if linked is None:
                        raise DomainError("invalid_original_event", "Dividend correction references an unknown imported dividend.", field="original_event_id")
                    event["original_event_id"] = str(linked["id"])
                _validate_command(scope, {"action": "event", "data": event}, user_id)
                external_id = import_identity(event)
                existing = identical_import(existing_by_external, event)
                canonical = import_payload(event)
                if not existing:
                    obj = InvestmentEvent.objects.create(scope=scope, account=accounts_by_id[account_id], owner_user_id=accounts_by_id[account_id].owner_user_id, family_id=scope.family_id, kind=event["kind"], trade_date=date.fromisoformat(event["trade_date"]), sequence=event.get("sequence"), payload={**canonical, "raw_source": event.get("raw_source", data.get("raw_source", {}))}, external_id=external_id)
                    ids.append(str(obj.id))
                    sync_ledger_posting(event=obj, account=accounts_by_id[account_id], actor_user_id=user_id)
                    index_import_event(existing_by_external, _json_event(obj))
                current = existing_by_external.get((account_id, external_id)) or existing_by_external[(account_id, event["id"])]
                index_import_event(existing_by_external, current, source_id=row.get("id"))
                used_ids.append(current["id"])
            rates = package.get("rates", [])
            if not isinstance(rates, list) or any(not isinstance(rate, dict) for rate in rates):
                raise DomainError("invalid_import", "rates must be a list of objects.")
            for price in package.get("prices", []):
                if not isinstance(price, dict):
                    raise DomainError("invalid_import", "prices must be a list of objects.")
                iid = str(instrument_map.get(str(price.get("instrument_id")), price.get("instrument_id")))
                if iid not in instruments_by_id:
                    raise DomainError("invalid_import_mapping", "Imported price instrument is not in this scope.")
                quote, created = PriceSnapshot.objects.get_or_create(scope=scope, instrument_id=iid, currency=price["currency"], price=Decimal(str(price["price"])), price_date=date.fromisoformat(price["date"]), voided_at=None, defaults={"owner_user_id": int(user_id), "family_id": scope.family_id, "source": price.get("source", "import")})
                used_prices.append(str(quote.pk))
                if created: new_prices.append(str(quote.pk))
            from .import_undo import capture
            effects = capture(scope, resources, ids, new_prices, used_ids, used_prices, rates=package.get("rates", []))
            ImportBatch.objects.create(scope=scope, actor_user_id=int(user_id), digest=_digest(package), row_ids=ids, raw_source=data.get("raw_source", {}), rates=rates, effects=effects)
        elif action == "archive":
            obj = InvestmentAccount.objects.get(scope=scope, pk=data["account_id"]); obj.archived_at = timezone.now(); obj.save(update_fields=["archived_at"])
        elif action == "legacy_link":
            obj = InvestmentAccount.objects.get(scope=scope, pk=data["account_id"]); obj.linked_account_id = data.get("linked_account_id"); obj.save(update_fields=["linked_account_id"])
        else:
            account = InvestmentAccount.objects.get(scope=scope, pk=data["account_id"]); event_id = command.get("event_id")
            if event_id:
                ev = InvestmentEvent.objects.select_for_update().filter(scope=scope, pk=event_id, deleted_at__isnull=True).first()
                if not ev: raise DomainError("not_found", "Investment event not found.")
                if command.get("delete"):
                    ev.deleted_at = timezone.now(); ev.revision += 1; ev.save(update_fields=["deleted_at", "revision"])
                    sync_ledger_posting(event=ev, account=account, actor_user_id=user_id)
                else:
                    if command.get("expected_event_revision") != ev.revision: raise DomainError("event_revision_conflict", "Investment event has changed.")
                    old_account = ev.account
                    new_account = InvestmentAccount.objects.get(scope=scope, pk=data["account_id"])
                    if old_account.pk != new_account.pk:
                        remove_ledger_posting(event=ev, account=old_account, actor_user_id=user_id)
                        ev.account = new_account
                    ev.kind = data["kind"]; ev.trade_date = date.fromisoformat(data["trade_date"]); ev.sequence = data.get("sequence"); ev.payload = dict(data); ev.revision += 1; ev.save(update_fields=["account", "kind", "trade_date", "sequence", "payload", "revision"])
                    sync_ledger_posting(event=ev, account=new_account, actor_user_id=user_id)
            else:
                created = InvestmentEvent.objects.create(scope=scope, account=account, owner_user_id=account.owner_user_id, family_id=scope.family_id, kind=data["kind"], trade_date=date.fromisoformat(data["trade_date"]), sequence=data.get("sequence"), payload=dict(data))
                sync_ledger_posting(event=created, account=account, actor_user_id=user_id)
        # Rebuild before acknowledging the commit.  Any oversell, cash deficit,
        # ambiguous order, or invalid rate rolls back the entire transaction.
        _replay(scope, include_audit=not compact)
        scope.revision += 1; scope.save(update_fields=["revision", "updated_at"])
        # PWA confirms the mutation with a bounded immutable receipt, then reads
        # its paginated authenticated target. Never serialize the whole ledger
        # or replay it a second time just to acknowledge a successful write.
        result = {"confirmed": True, "revision": scope.revision, "scope_id": str(scope.pk)} if compact else state(user_id, family_id=family_id)
        if compact and (scope.is_demo or real_selected()) and action == 'event' and not command.get('delete') and data.get('instrument_id'):
            result['instrument_id'] = data['instrument_id']
        IdempotencyReceipt.objects.create(scope=scope, actor_user_id=int(user_id), key=key, digest=digest, result=result)
        return result
