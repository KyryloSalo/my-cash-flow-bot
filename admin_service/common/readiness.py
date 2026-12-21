"""No external APIs, financial writes or customer data in readiness checks."""
from __future__ import annotations
import time

BEAT_KEY = "vydno:health:beat"
QUEUE_KEY = "vydno:health:queue"


def _redis_client():
    from django.conf import settings
    from redis import Redis
    return Redis.from_url(settings.REDIS_URL, socket_connect_timeout=1, socket_timeout=1)


def _database():
    from django.db import connection
    from django.db.migrations.executor import MigrationExecutor
    with connection.cursor() as cursor:
        cursor.execute("SELECT 1")
        if cursor.fetchone()[0] != 1:
            return False
    executor = MigrationExecutor(connection)
    if executor.migration_plan(executor.loader.graph.leaf_nodes()):
        return False
    return {'users','accounts','transactions','feedback_items_tags'} <= set(connection.introspection.table_names())


def _redis():
    return bool(_redis_client().ping())


def _worker(app=None):
    if app is None:
        from config.celery import app
    responses = app.control.inspect(timeout=1).ping() or {}
    return any(value.get('ok') == 'pong' for value in responses.values())


def _fresh(key, limit, client=None):
    value = (_redis_client() if client is None else client).get(key)
    if value is None:
        return False
    age = time.time() - float(value)
    return 0 <= age <= limit


def _beat():
    return _fresh(BEAT_KEY, 60)


def _queue_lag():
    # A short-expiry no-op must be consumed on the default queue every 30s.
    # This is bounded queue progress, not an exact oldest-message-age metric.
    return _fresh(QUEUE_KEY, 120)


def _billing_lag():
    from datetime import timedelta
    from django.utils import timezone
    from subscriptions.models import Payment, Subscription
    cutoff=timezone.now()-timedelta(minutes=20)
    return not (
        Payment.objects.filter(provider='monobank',status='pending',created_at__lt=cutoff).exists()
        or Subscription.objects.filter(
            provider='monobank', auto_renew=True, next_charge_at__lt=cutoff,
            user__billing_profile__provider='monobank',
            user__billing_profile__auto_renew_enabled=True,
            user__billing_profile__card_token__gt='',
        ).exists()
    )


def readiness_status(*, checks=None):
    checks = checks if checks is not None else {
        'database': _database, 'redis': _redis, 'worker': _worker,
        # Provider-pending charges are valid business state and can remain
        # pending after a successful reconciliation.  Runtime readiness is
        # guarded by worker, beat and queue progress instead.
        'beat': _beat, 'queue_lag': _queue_lag,
    }
    results = {}
    for name, check in checks.items():
        try:
            results[name] = 'ok' if check() else 'failed'
        except Exception:
            results[name] = 'failed'
    return {'ready': bool(results) and all(v=='ok' for v in results.values()), 'checks':results}


def ready(request):
    from django.http import JsonResponse
    result=readiness_status()
    return JsonResponse(result,status=200 if result['ready'] else 503)


def live(request):
    from django.http import JsonResponse
    return JsonResponse({'alive':True})


def _container_check(mode):
    import os
    from redis import Redis

    # Mirror config.settings without booting the Django application registry.
    url = os.getenv('REDIS_URL', '').strip() or 'redis://redis:6379/0'
    client = Redis.from_url(url, socket_connect_timeout=1, socket_timeout=1)

    def ping_worker():
        from celery import Celery
        with Celery('probe', broker=url, fixups=[], set_as_current=False) as app:
            app.conf.update(broker_connection_timeout=2, broker_transport_options={
                'socket_connect_timeout': 2, 'socket_timeout': 2,
            })
            return _worker(app)

    check = ping_worker if mode == 'worker' else lambda: _fresh(BEAT_KEY, 60, client)
    return readiness_status(checks={'redis': client.ping, mode: check})


if __name__ == '__main__':
    import os, sys
    mode=sys.argv[1] if len(sys.argv)>1 else 'ready'
    if mode in ('beat', 'worker'):
        result = _container_check(mode)
    else:
        os.environ.setdefault('DJANGO_SETTINGS_MODULE','config.settings')
        import django
        django.setup()
        result=readiness_status()
    import json
    print(json.dumps(result))
    raise SystemExit(0 if result['ready'] else 1)
