"""Shared cache for PUBLIC completed market bars, never actor financial data.

Redis keys are versioned and expire; no global Django cache setting is changed.
Current quotes retain their existing shorter cache policy.
"""
import hashlib
import json
from time import time
import httpx
from redis.exceptions import RedisError

from miniapp.yahoo_quotes import _guard_redis

PREFIX = 'investments:market-history:v1'
RETENTION = 24 * 60 * 60
MAX_CACHE_BYTES = 2 * 1024 * 1024


def cached_series(provider, key, loader, *, fresh_for, redis=None, now=None):
    if redis is None:
        with _guard_redis() as connection:
            return cached_series(provider, key, loader, fresh_for=fresh_for, redis=connection, now=now)
    now = time() if now is None else now
    cache_key = f'{PREFIX}:{provider}:' + hashlib.sha256(key.encode()).hexdigest()
    saved = redis.get(cache_key)
    try:
        if saved is not None and len(saved) > MAX_CACHE_BYTES:
            raise ValueError('oversized_history_cache')
        saved = json.loads(saved) if saved is not None else None
        if saved is not None and (not isinstance(saved, dict) or not isinstance(saved.get('data'), (dict, list))
                or not isinstance(saved.get('fetched_at'), (int, float))
                or not isinstance(saved.get('fresh_until'), (int, float))):
            raise ValueError('invalid_history_cache')
    except (TypeError, json.JSONDecodeError) as error:
        raise ValueError('invalid_history_cache') from error
    if saved is not None and now - saved['fetched_at'] >= RETENTION:
        saved = None
    if saved is not None and now < saved['fresh_until']:
        return {**saved, 'stale': False}
    blocked_key = f'{PREFIX}:blocked:{provider}'
    if redis.get(blocked_key):
        if saved is not None:
            return {**saved, 'stale': True}
        raise ValueError('history_provider_backoff')
    # Hold the lease through the cooldown, also after failure. No waiters block
    # HTTP threads and an unavailable provider cannot be hammered by siblings.
    if not redis.set(cache_key + ':refresh', 1, nx=True, ex=30):
        if saved is not None:
            return {**saved, 'stale': True}
        raise ValueError('history_refresh_in_progress')
    budget_key = f'{PREFIX}:budget:{provider}:{int(now) // 60}'
    with redis.pipeline(transaction=True) as pipeline:
        count, _ = pipeline.incr(budget_key).expire(budget_key, 120).execute()
    if count > 30:
        if saved is not None:
            return {**saved, 'stale': True}
        raise ValueError('history_provider_budget_exhausted')
    try:
        data = loader()
    except (ValueError, OSError, httpx.HTTPError) as error:
        if isinstance(error, httpx.HTTPStatusError) and error.response.status_code in {418, 429}:
            try:
                delay = int(error.response.headers.get('Retry-After', '60'))
            except (TypeError, ValueError):
                delay = 60
            redis.set(blocked_key, 1, ex=max(30, min(delay, 7 * 86400)))
        if saved is not None and now - saved['fetched_at'] < RETENTION:
            return {**saved, 'stale': True}
        raise
    result = {'data': data, 'fetched_at': now, 'fresh_until': now + min(fresh_for, RETENTION), 'stale': False}
    encoded = json.dumps(result, separators=(',', ':'), allow_nan=False)
    if len(encoded.encode('utf-8')) > MAX_CACHE_BYTES:
        raise ValueError('oversized_history_payload')
    redis.set(cache_key, encoded, ex=RETENTION)
    return result
