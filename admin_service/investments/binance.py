"""Public Binance Spot market data with a bounded Django-cache layer.

Only public endpoints are used. Symbols are grouped by base asset so BTC/USDT
and BTC/EUR resolve to one native instrument with multiple listings.
"""
import json
import re
from collections.abc import Mapping
from decimal import Decimal, InvalidOperation
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from django.core.cache import cache
from django.utils import timezone

BASE_URL = "https://data-api.binance.vision/api/v3"
CATALOG_KEY = "investments:binance:exchange-info:v1"
CATALOG_TTL = 6 * 60 * 60
TICKER_TTL = 60
CATALOG_LAST_GOOD = CATALOG_KEY + ':last-good'
CATALOG_META = CATALOG_KEY + ':meta'
LAST_GOOD_TTL = 7 * 24 * 60 * 60
ASSET_NAMES = {'BTC': 'Bitcoin Біткоїн Биткоин', 'ETH': 'Ethereum Ефіріум', 'SOL': 'Solana', 'BNB': 'Binance Coin', 'DOGE': 'Dogecoin'}


def _fetch_json(path, params=None):
    url = f"{BASE_URL}/{path}"
    if params:
        url += "?" + urlencode(params)
    request = Request(url, headers={"Accept": "application/json", "User-Agent": "cash-flow-bot/1.0"})
    with urlopen(request, timeout=8) as response:
        return json.loads(response.read(64 * 1024 * 1024))


def catalog(*, refresh=False):
    if not refresh:
        cached = cache.get(CATALOG_KEY)
        if cached:
            return cached
    try:
        payload = _fetch_json("exchangeInfo")
        if not isinstance(payload, dict) or not isinstance(payload.get('symbols'), list) or not payload['symbols']:
            raise ValueError('invalid_catalog')
        if any(not isinstance(row, Mapping) or any(
                not isinstance(row.get(field), str) or not row[field]
                for field in ('symbol', 'baseAsset', 'quoteAsset', 'status'))
                for row in payload['symbols']):
            raise ValueError('invalid_catalog_entry')
    except (OSError, ValueError) as exc:
        previous = cache.get(CATALOG_LAST_GOOD)
        if previous:
            cache.set(CATALOG_META, {**previous['meta'], 'stale': True}, LAST_GOOD_TTL)
            return previous['symbols']
        raise ValueError('binance_unavailable') from exc
    symbols = []
    for row in payload.get("symbols", []):
        if row.get("status") != "TRADING" or not row.get("baseAsset") or not row.get("quoteAsset"):
            continue
        if row.get('isSpotTradingAllowed') is False:
            continue
        if row.get('permissions') and 'SPOT' not in row['permissions']:
            continue
        symbols.append({
            "symbol": row["symbol"], "base_asset": row["baseAsset"],
            "quote_asset": row["quoteAsset"], "status": row["status"],
        })
    if not symbols:
        previous = cache.get(CATALOG_LAST_GOOD)
        if previous:
            cache.set(CATALOG_META, {**previous['meta'], 'stale': True}, LAST_GOOD_TTL)
            return previous['symbols']
        raise ValueError('empty_spot_catalog')
    meta = {'as_of': timezone.now().isoformat(), 'stale': False, 'source': 'binance'}
    cache.set(CATALOG_KEY, symbols, CATALOG_TTL)
    cache.set(CATALOG_LAST_GOOD, {'symbols': symbols, 'meta': meta}, LAST_GOOD_TTL)
    cache.set(CATALOG_META, meta, LAST_GOOD_TTL)
    return symbols


def catalog_info():
    return cache.get(CATALOG_META) or {'as_of': None, 'stale': True, 'source': 'binance'}


def search(query=""):
    q = str(query or "").strip().upper()
    rows = []
    for listing in catalog():
        haystack = (listing["symbol"], listing["base_asset"], listing["quote_asset"], ASSET_NAMES.get(listing['base_asset'], '').upper())
        if q and not any(q in part for part in haystack):
            continue
        rows.append(listing)
    return sorted(rows, key=lambda row: row["symbol"])


def resolve_symbol(symbol):
    symbol = str(symbol or "").strip().upper()
    for row in catalog():
        if row["symbol"] == symbol:
            return row
    raise ValueError("unknown_symbol")


def verified_quote_currency(symbol):
    """Resolve the pair's native unit; a saved listing is not currency evidence."""
    if not isinstance(symbol, str) or not re.fullmatch(r'[A-Z0-9]{5,25}', symbol):
        raise ValueError('invalid_binance_symbol')
    pair = resolve_symbol(symbol)
    if not isinstance(pair, dict):
        raise ValueError('invalid_binance_catalog_pair')
    base, quote = pair.get('base_asset'), pair.get('quote_asset')
    if (pair.get('symbol') != symbol or not isinstance(base, str)
            or not isinstance(quote, str) or not re.fullmatch(r'[A-Z0-9]{1,20}', base)
            or not re.fullmatch(r'[A-Z0-9]{2,12}', quote) or base + quote != symbol):
        raise ValueError('invalid_binance_catalog_pair')
    return quote


def ticker(symbol):
    symbol = str(symbol or "").strip().upper()
    if not symbol or not symbol.isascii() or not symbol.isalnum():
        raise ValueError("invalid_symbol")
    key = f"investments:binance:ticker:v1:{symbol}"
    cached = cache.get(key)
    if cached:
        return cached
    try:
        payload = _fetch_json("ticker/price", {"symbol": symbol})
        price = Decimal(str(payload["price"]))
    except (OSError, KeyError, ValueError, InvalidOperation) as exc:
        previous = cache.get(key + ':last-good')
        if previous:
            return {**previous, 'stale': True}
        raise ValueError("invalid_ticker") from exc
    if not price.is_finite() or price <= 0:
        raise ValueError("invalid_ticker")
    quote = next((row["quote_asset"] for row in catalog() if row["symbol"] == symbol), None)
    if quote is None:
        raise ValueError("unknown_symbol")
    result = {"symbol": symbol, "price": format(price, "f"), "quote_asset": quote, "source": "binance", "as_of": timezone.now().isoformat(), "stale": False}
    cache.set(key, result, TICKER_TTL)
    cache.set(key + ':last-good', result, LAST_GOOD_TTL)
    return result
