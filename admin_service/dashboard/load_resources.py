"""Local-only PostgreSQL/Redis load instrumentation. No production collectors."""
from concurrent.futures import wait
from contextlib import contextmanager
import json
import time


def drain(read_count, initial, timeout=1.0):
    # Client close and PostgreSQL backend exit are asynchronous across Docker TCP.
    deadline = time.monotonic() + timeout
    count = read_count()
    while count > initial and time.monotonic() < deadline:
        time.sleep(.02)
        count = read_count()
    return count


def validate_batch(row, *, clients, admin, iterations):
    if row['samples'] < 5 or row['requests'] != clients * iterations or row['errors']:
        raise AssertionError('Insufficient samples, missing PWA telemetry or HTTP errors')
    if row['rss_growth'] > 64 * 1024**2:
        raise AssertionError('Worker RSS grew by more than 64 MiB')
    if not row['initial'] < row['connections'] <= row['initial'] + clients + int(admin):
        raise AssertionError('Missing activity or excess PostgreSQL clients')
    if row['connections'] > row['limit'] * .8 or row['final'] > row['initial']:
        raise AssertionError('Connection budget or backend cleanup failed')
    if any(row[key] != 0 for key in ('locks', 'depth', 'age', 'retries')):
        raise AssertionError('Lock waits, unknown queue age or unexpected queue work')


@contextmanager
def measure_batch(*, clients, admin, iterations):
    import psutil
    from django.conf import settings
    from django.db import connection
    from redis import Redis
    from common.monitor_metrics import PREFIX, queue_metrics

    if (connection.vendor != 'postgresql' or connection.settings_dict['NAME'] != 'test_vcc'
            or connection.settings_dict['HOST'] != '127.0.0.1'
            or not settings.REDIS_URL.startswith('redis://127.0.0.1:')
            or settings.REDIS_URL != settings.CELERY_BROKER_URL):
        raise RuntimeError('Requires the disposable load runner')
    process = psutil.Process()
    with Redis.from_url(settings.REDIS_URL, decode_responses=True, socket_timeout=2) as broker, connection.cursor() as cursor:
        def counters():
            rows = [broker.hmget(key, 'requests', 'errors') for key in broker.scan_iter(match=PREFIX + '*')]
            return [sum(int(row[i] or 0) for row in rows) for i in (0, 1)]

        def status():
            cursor.execute("""SELECT count(*), count(*) FILTER (WHERE wait_event_type='Lock'),
                                     current_setting('max_connections')::int
                                FROM pg_stat_activity WHERE datname=current_database()
                                 AND backend_type='client backend'""")
            return cursor.fetchone()

        def sample():
            depth, age, retries = queue_metrics(broker)
            if age is None:
                raise AssertionError('Unknown queue age')
            return (process.memory_info().rss, *status(), depth, age, retries)

        def observe(futures):
            pending = futures
            while pending:
                _, pending = wait(pending, timeout=.04)
                readings.append(sample())
                if time.monotonic() > deadline:
                    raise AssertionError('Load workers timed out')

        before, errors = counters()
        readings = [sample()]
        deadline = time.monotonic() + 90
        yield observe
        initial = readings[0][1]
        final = drain(lambda: status()[0], initial)
        requests, failures = counters()
        rss, peak, locks, limit, depth, age, retries = map(max, zip(*readings))
        row = dict(clients=clients, admin=admin, samples=len(readings), requests=requests-before,
                   errors=failures-errors, rss_peak=rss, rss_growth=rss-readings[0][0], connections=peak,
                   initial=initial, final=final, limit=limit, locks=locks, depth=depth, age=age, retries=retries)
        print('VCC resources', json.dumps(row, sort_keys=True), flush=True)
        validate_batch(row, clients=clients, admin=admin, iterations=iterations)
