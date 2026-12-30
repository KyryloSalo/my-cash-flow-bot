from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from time import time
from urllib.parse import quote

import httpx
from django.conf import settings
from django.utils import timezone
from redis import Redis
from redis.exceptions import RedisError

CACHE_TTL = timedelta(hours=1)
YAHOO_GUARD_PREFIX = "vydno:yahoo:v1"
QUOTE_WINDOW_SECONDS = 60
QUOTE_REQUEST_LIMIT = 20
QUOTE_PROVIDER_LIMIT = 30
QUOTE_REFRESH_COOLDOWN = 30
SYMBOL_RE = re.compile(r"^[A-Z0-9][A-Z0-9.=-]{0,14}$")
CURRENCY_RE = re.compile(r"^[A-Z]{3}$")


class YahooQuoteError(ValueError):
    pass


def _guard_redis():
    return Redis.from_url(settings.REDIS_URL, socket_connect_timeout=1, socket_timeout=1)


def _consume_budget(redis, scope, limit):
    window, offset = divmod(int(time()), QUOTE_WINDOW_SECONDS)
    key = f"{YAHOO_GUARD_PREFIX}:{scope}:{window}"
    retry_after = QUOTE_WINDOW_SECONDS - offset
    # Increment and expire as one transaction; a failed client cannot leave an immortal counter.
    with redis.pipeline(transaction=True) as pipe:
        count, _ = pipe.incr(key).expire(key, QUOTE_WINDOW_SECONDS * 2).execute()
    return retry_after if count > limit else 0


def quote_retry_after(actor_id):
    """Shared budget for all explicit quote endpoints for one authenticated user."""
    try:
        with _guard_redis() as redis:
            return _consume_budget(redis, f"user:{actor_id}", QUOTE_REQUEST_LIMIT)
    except RedisError as exc:
        raise YahooQuoteError("Yahoo quote unavailable") from exc


def _admit_refresh(symbol, *, history=False):
    try:
        with _guard_redis() as redis:
            # Quote and daily history have different caches and can each refresh
            # once per symbol, but both draw on the same upstream budget.
            # Do not release the key early: sibling workers must back off after an outage.
            series = "history-refresh" if history else "refresh"
            if not redis.set(f"{YAHOO_GUARD_PREFIX}:{series}:{symbol}", 1, nx=True, ex=QUOTE_REFRESH_COOLDOWN):
                return False
            return _consume_budget(redis, "provider", QUOTE_PROVIDER_LIMIT) == 0
    except RedisError:
        # When the shared guards cannot be enforced, serve a saved quote or fail closed.
        return False


def admit_history_refresh(symbol, *, explicit_dates=False):
    symbol = validate_symbol(symbol)
    # A daily retry after an aggregated max series gets its own cooldown,
    # and consumes a second slot from the same shared provider budget.
    return _admit_refresh(f"explicit:{symbol}" if explicit_dates else symbol, history=True)


@dataclass(frozen=True)
class Quote:
    symbol: str
    price: Decimal
    currency: str
    as_of: object
    stale: bool = False


def validate_symbol(symbol: str) -> str:
    value = str(symbol or "").strip().upper()
    if not SYMBOL_RE.fullmatch(value):
        raise YahooQuoteError("Invalid ticker")
    return value


def validate_currency(currency: str) -> str:
    raw = str(currency or "").strip()
    # Yahoo uses minor-unit quote currencies for several foreign listings.
    # Preserve the quote currency for valuation and expose the unit explicitly.
    value = {"GBp": "GBP", "ZAc": "ZAR", "ILA": "ILS"}.get(raw, raw.upper())
    if not CURRENCY_RE.fullmatch(value):
        raise YahooQuoteError("Invalid currency")
    return value


def _price(meta: dict, result: dict) -> Decimal:
    raw = meta.get("regularMarketPrice")
    if raw is None:
        values = (result.get("indicators") or {}).get("quote") or []
        closes = (values[0] if values else {}).get("close") or []
        raw = next((v for v in reversed(closes) if v is not None), None)
    try:
        value = Decimal(str(raw))
    except (InvalidOperation, TypeError):
        raise YahooQuoteError("Yahoo returned no valid price")
    if not value.is_finite() or value <= 0:
        raise YahooQuoteError("Yahoo returned invalid price")
    return value.quantize(Decimal("0.00000001"))


def fetch_yahoo_quote(symbol: str, *, client: httpx.Client | None = None) -> Quote:
    symbol = validate_symbol(symbol)
    owned = client is None
    client = client or httpx.Client(timeout=8.0, headers={"User-Agent": "MyCashFlowBot/1.0"})
    try:
        response = client.get(f"https://query1.finance.yahoo.com/v8/finance/chart/{quote(symbol, safe='')}", params={"range": "1d", "interval": "1d"})
        response.raise_for_status()
        payload = response.json()
        result = ((payload.get("chart") or {}).get("result") or [None])[0]
        if not result:
            raise YahooQuoteError("Yahoo returned no quote")
        meta = result.get("meta") or {}
        timestamp = meta.get("regularMarketTime")
        if not timestamp:
            raise YahooQuoteError("Yahoo returned no quote timestamp")
        price = _price(meta, result)
        if meta.get("currency") in {"GBp", "ZAc", "ILA"}:
            price = (price / Decimal("100")).quantize(Decimal("0.00000001"))
        return Quote(symbol, price, validate_currency(meta.get("currency")), datetime.fromtimestamp(int(timestamp), tz=UTC))
    except (httpx.HTTPError, ValueError, KeyError, IndexError, TypeError) as exc:
        if isinstance(exc, YahooQuoteError):
            raise
        raise YahooQuoteError("Yahoo quote unavailable") from exc
    finally:
        if owned:
            client.close()


def search_yahoo_instruments(query: str, *, client: httpx.Client | None = None) -> list[dict]:
    """Suggestions, not verified identity or tax metadata. Never create records here."""
    query = str(query or "").strip()
    if not 2 <= len(query) <= 64 or not re.fullmatch(r"[\w .&/-]+", query, re.UNICODE):
        raise YahooQuoteError("Invalid search query")
    owned = client is None
    client = client or httpx.Client(timeout=8.0, headers={"User-Agent": "MyCashFlowBot/1.0"})
    try:
        response = client.get("https://query1.finance.yahoo.com/v1/finance/search",
                              params={"q": query, "quotesCount": 8, "newsCount": 0})
        response.raise_for_status()
        quotes = response.json().get("quotes")
        if not isinstance(quotes, list):
            raise YahooQuoteError("Yahoo search unavailable")
        rows, seen = [], set()
        for item in quotes:
            if not isinstance(item, dict) or item.get("quoteType") not in {"EQUITY", "ETF"}:
                continue
            try:
                symbol = validate_symbol(item.get("symbol"))
            except YahooQuoteError:
                continue
            if symbol in seen:
                continue
            seen.add(symbol)
            title = item.get("longname") or item.get("shortname") or symbol
            exchange = item.get("exchDisp") or item.get("exchange") or ""
            rows.append({"symbol": symbol, "name": str(title)[:160] if isinstance(title, str) else symbol,
                         "asset_type": "etf" if item["quoteType"] == "ETF" else "stock",
                         "exchange": str(exchange)[:64] if isinstance(exchange, str) else ""})
        return rows
    except (httpx.HTTPError, ValueError, TypeError) as exc:
        if isinstance(exc, YahooQuoteError):
            raise
        raise YahooQuoteError("Yahoo search unavailable") from exc
    finally:
        if owned:
            client.close()


def cached_yahoo_search(query: str, *, client: httpx.Client | None = None) -> list[dict]:
    """Share bounded provider lookups across workers; fail closed without Redis."""
    query = str(query or "").strip()
    if not 2 <= len(query) <= 64 or not re.fullmatch(r"[\w .&/-]+", query, re.UNICODE):
        raise YahooQuoteError("Invalid search query")
    digest = hashlib.sha256(query.casefold().encode("utf-8")).hexdigest()
    key = f"{YAHOO_GUARD_PREFIX}:suggest:{digest}"
    try:
        with _guard_redis() as redis:
            saved = redis.get(key)
            if saved is not None:
                rows = json.loads(saved)
                if not isinstance(rows, list) or any(
                    not isinstance(row, dict)
                    or not isinstance(row.get("symbol"), str)
                    or not SYMBOL_RE.fullmatch(row["symbol"])
                    or row.get("asset_type") not in {"stock", "etf"}
                    or not isinstance(row.get("name"), str)
                    or not isinstance(row.get("exchange"), str)
                    for row in rows
                ):
                    raise YahooQuoteError("Yahoo search cache unavailable")
                return rows
            if _consume_budget(redis, "provider", QUOTE_PROVIDER_LIMIT):
                raise YahooQuoteError("Yahoo search temporarily limited")
            rows = search_yahoo_instruments(query, client=client)
            redis.set(key, json.dumps(rows, ensure_ascii=False), ex=60)
            return rows
    except (RedisError, ValueError, TypeError) as exc:
        if isinstance(exc, YahooQuoteError):
            raise
        raise YahooQuoteError("Yahoo search unavailable") from exc


def get_cached_quote(symbol: str, *, cache_model, client: httpx.Client | None = None, now=None,
                     ttl: timedelta = CACHE_TTL) -> Quote:
    symbol = validate_symbol(symbol)
    if not isinstance(ttl, timedelta) or not timedelta(minutes=1) <= ttl <= CACHE_TTL:
        raise YahooQuoteError("Invalid quote cache freshness")
    now = now or timezone.now()
    cached = cache_model.objects.filter(symbol=symbol).first()
    if cached and now - cached.fetched_at < ttl:
        return Quote(symbol, Decimal(cached.price), cached.currency, cached.as_of, False)
    try:
        if not _admit_refresh(symbol):
            raise YahooQuoteError("Yahoo quote refresh temporarily unavailable")
        fresh = fetch_yahoo_quote(symbol, client=client)
    except YahooQuoteError:
        if cached:
            return Quote(symbol, Decimal(cached.price), cached.currency, cached.as_of, True)
        raise
    cache_model.objects.update_or_create(symbol=symbol, defaults={"price": fresh.price, "currency": fresh.currency, "as_of": fresh.as_of, "fetched_at": now})
    return fresh
