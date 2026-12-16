"""Fixed-cardinality, five-minute PWA telemetry. Never stores URLs, bodies or IDs."""
import json
import math
import time
from functools import lru_cache
from django.conf import settings
from redis import Redis

BUCKETS = (50, 100, 250, 500, 1000, 2000, 5000, 10000)
PREFIX = "monitor:pwa:v1:"
RETRY_PREFIX = 'monitor:celery:retries:'


def stamp_enqueue(headers=None, **kwargs):
    if headers is not None:
        headers['vydno_enqueued_at'] = int(time.time())


def count_retry(**kwargs):
    try:
        key = RETRY_PREFIX + str(int(time.time() // 60))
        client().pipeline().incr(key).expire(key, 600).execute()
    except Exception:
        pass  # Never change Celery retry behaviour on a telemetry failure.


def queue_metrics(redis, *, now=None, queue='celery'):
    """Sample only the next message in each Redis priority lane. Never decode task bodies."""
    from kombu.transport.redis import Channel
    now = int(time.time()) if now is None else now
    pipe = redis.pipeline()
    for priority in Channel.priority_steps:
        key = queue + Channel.sep + str(priority) if priority else queue
        pipe.llen(key).lindex(key, -1)
    for minute in range(now // 60 - 5, now // 60):
        pipe.get(RETRY_PREFIX + str(minute))
    values = pipe.execute()
    depth, age = 0, 0
    for length, message in zip(values[:-5:2], values[1:-5:2]):
        depth += length
        if length and age is not None:
            try:
                stamp = json.loads(message)['headers']['vydno_enqueued_at']
                age = max(age, now - stamp) if type(stamp) is int and 0 < stamp <= now else None
            except (TypeError, ValueError, KeyError, RecursionError):
                age = None
    return depth, age, sum(int(n or 0) for n in values[-5:])


@lru_cache(maxsize=2)
def _pooled_client(url):
    return Redis.from_url(url, decode_responses=True, max_connections=16,
                          socket_connect_timeout=0.05, socket_timeout=0.05)


def client():
    return _pooled_client(settings.REDIS_URL)


def _record(values):
    try:
        key = PREFIX + str(int(time.time() // 60))
        pipe = client().pipeline(transaction=False)
        for name, value in values.items():
            pipe.hincrby(key, name, value)
        pipe.expire(key, 600)
        pipe.execute()
    except Exception:
        # Telemetry is never a dependency of the financial/product request.
        pass


def record_http(elapsed_ms, status_code):
    values = {"requests": 1, "errors": int(status_code >= 500)}
    values.update({f"le_{bound}": int(elapsed_ms <= bound) for bound in BUCKETS})
    _record(values)


def record_js_error():
    """Call only after the existing authenticated, validated client-event ingress."""
    _record({"js_errors": 1})


def summarize(rows):
    totals = {key: sum(int(row.get(key, 0)) for row in rows) for key in ("requests", "errors", "js_errors", *(f"le_{b}" for b in BUCKETS))}
    count = totals["requests"]
    p95 = next((b for b in BUCKETS if count and totals[f"le_{b}"] >= math.ceil(count * .95)), None)
    return {"requests": count, "errors": totals["errors"], "error_percent": 100 * totals["errors"] / count if count else None, "p95_ms_upper_bound": p95, "js_errors": totals["js_errors"], "window": "5 завершених хвилин", "overflow": bool(count and p95 is None)}


def read_window():
    minute = int(time.time() // 60)
    pipe = client().pipeline(transaction=False)
    for bucket in range(minute - 5, minute):
        pipe.hgetall(PREFIX + str(bucket))
    return summarize(pipe.execute())


class RequestMetricsMiddleware:
    def __init__(self, get_response):
        self.get_response = get_response

    def __call__(self, request):
        started = time.monotonic()
        response = self.get_response(request)
        match = getattr(request, "resolver_match", None)
        if match and "miniapp" in match.namespaces:
            record_http((time.monotonic() - started) * 1000, response.status_code)
        return response
