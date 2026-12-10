"""Independent spot quote for current USD display conversion, not ledger FX."""
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import re

import httpx
from django.core.cache import cache


COINBASE_TICKER = 'https://api.exchange.coinbase.com/products/USDT-USD/ticker'
CACHE_KEY = 'investments:display-fx:coinbase:USDT-USD:v1'
FRESH_FOR = timedelta(minutes=15)
KEEP_FOR = timedelta(days=1)
CLOCK_SKEW = timedelta(minutes=1)
RETRY_SECONDS = 60


def _read_quote(now):
    response = httpx.get(COINBASE_TICKER, timeout=2.0, headers={'User-Agent': 'MyCashFlowBot/1.0'})
    response.raise_for_status()
    payload = response.json()
    raw, stamp = payload['price'], payload['time']
    if not isinstance(raw, str) or not re.fullmatch(r'[0-9]{1,8}(?:\.[0-9]{1,18})?', raw):
        raise ValueError('Invalid Coinbase USDT/USD price')
    as_of = datetime.fromisoformat(stamp)
    if (as_of.utcoffset() is None or not now - KEEP_FOR <= as_of <= now + CLOCK_SKEW
            or Decimal(raw) <= 0):
        raise ValueError('Invalid Coinbase USDT/USD quote')
    return format(Decimal(raw), 'f'), as_of.astimezone(timezone.utc)


def coinbase_usdt_quote(*, now=None):
    now = now or datetime.now(timezone.utc)
    cached = cache.get(CACHE_KEY)
    if cached and now - cached[1] <= FRESH_FOR:
        rate, as_of = cached
    else:
        if cache.add(f'{CACHE_KEY}:retry', True, timeout=RETRY_SECONDS):
            try:
                fresh = _read_quote(now)
            except (httpx.HTTPError, KeyError, TypeError, ValueError):
                fresh = None
            if fresh is not None and (cached is None or fresh[1] >= cached[1]):
                cache.set(CACHE_KEY, fresh, timeout=int(KEEP_FOR.total_seconds()))
                cached = fresh
        if not cached or now - cached[1] > KEEP_FOR:
            return None
        rate, as_of = cached
    return {'rate': rate, 'source': 'Coinbase USDT-USD', 'as_of': as_of.isoformat(),
            'stale': now - as_of > FRESH_FOR}
