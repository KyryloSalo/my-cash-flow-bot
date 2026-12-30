"""Bounded background-only collectors, with explicit provenance and unknowns."""
import json
import math
from datetime import timedelta
from pathlib import Path
from django.conf import settings
from django.db import connection
from django.utils import timezone
from django.utils.dateparse import parse_datetime
from common.monitor_metrics import client, queue_metrics, read_window
from common.monitoring import store_snapshot, transition


def check(label, status, detail):
    return {"label": label, "status": status, "detail": detail}


def dependencies():
    """Internal probes only. Never Telegram, reset-user dry runs or provider APIs."""
    results = []
    try:
        with connection.cursor() as cursor:
            cursor.execute("SET statement_timeout = '1500ms'") if connection.vendor == "postgresql" else None
            cursor.execute("SELECT 1")
            cursor.fetchone()
            results.append(check("База даних", "OK", "SELECT 1; джерело: поточне з’єднання застосунку"))
            if connection.vendor == "postgresql":
                cursor.execute("SELECT count(*), count(*) FILTER (WHERE wait_event_type = 'Lock'), current_setting('max_connections')::int FROM pg_stat_activity")
                count, blocked, maximum = cursor.fetchone()
                results.append(check("З’єднання PostgreSQL", "Попередження" if count / maximum > .8 or blocked else "OK", f"{count}/{maximum}; очікують блокування: {blocked}; pg_stat_activity"))
                cursor.execute("RESET statement_timeout")
    except Exception as exc:
        results.append(check("База даних", "Помилка", type(exc).__name__))
    try:
        from common.readiness import BEAT_KEY, QUEUE_KEY
        redis = client()
        redis.ping()
        info = redis.info("memory")
        results.append(check("Redis", "OK", f"PING; пам’ять Redis: {info.get('used_memory', 'невідомо')} байт"))
        import time
        for key, label, age_limit in [(BEAT_KEY, "Планувальник", 60), (QUEUE_KEY, "Контрольна задача", 120)]:
            raw = redis.get(key)
            age = time.time() - float(raw) if raw else None
            results.append(check(label, "OK" if age is not None and 0 <= age <= age_limit else "Помилка", f"Вік heartbeat: {int(age) if age is not None else 'немає'} с"))

    except Exception as exc:
        results.append(check("Redis", "Помилка", type(exc).__name__))
    return results


def read_evidence():
    """Optional read-only JSON mount from an operator-owned host/external exporter."""
    filename = getattr(settings, "MONITOR_EVIDENCE_FILE", "")
    if not filename:
        return {}
    try:
        with Path(filename).open("rb") as stream:
            raw = stream.read(65537)
        if len(raw) > 65536:
            return {}
        value = json.loads(raw)
        return value if isinstance(value, dict) else {}
    except (OSError, ValueError):
        return {}


def evidence_checks(evidence):
    rules = [
        ("cpu_percent", "CPU сервера", lambda v: v > 90, "%"),
        ("ram_used_percent", "RAM сервера", lambda v: v > 90, "%"),
        ("disk_free_percent", "Вільний диск сервера", lambda v: v < 15, "%"),
        ("uptime_seconds", "Час роботи сервера", lambda v: False, "с"),
        ("external_pwa_failures", "Зовнішня доступність PWA", lambda v: v >= 2, "послідовних збоїв"),
        ("backup_age_seconds", "Підтверджена позасерверна копія", lambda v: v > 7200, "с від підтвердження"),
        ("restore_age_seconds", "Перевірка відновлення", lambda v: v > 30 * 86400, "с від перевірки"),
        ("container_restarts", "Перезапуски контейнерів за 5 хв", lambda v: v > 0, ""),

        ("paid_without_access_count", "Оплата без доступу понад 5 хв", lambda v: v > 0, "випадків після звірки"),
        ("public_startup_failures", "Публічний запуск PWA", lambda v: v > 0, "невдалих кроків запуску"),
        ("isolated_auth_failures", "Вхід і підтвердження в ізольованій PWA", lambda v: v > 0, "збоїв тестового сценарію"),
    ]
    try:
        observed = parse_datetime(evidence.get("observed_at", ""))
        fresh = observed is not None and timezone.is_aware(observed) and timedelta(0) <= timezone.now() - observed <= timedelta(minutes=3)
    except (TypeError, ValueError, OverflowError):
        fresh = False
    cpu_observed = None
    try:
        cpu_observed = parse_datetime(evidence.get("cpu_observed_at", ""))
        cpu_fresh = (fresh and cpu_observed is not None and timezone.is_aware(cpu_observed)
                     and observed <= cpu_observed and timedelta(0) <= timezone.now() - cpu_observed <= timedelta(minutes=3))
    except (TypeError, ValueError, OverflowError):
        cpu_fresh = False
    results, metrics, signals = [], {}, []
    for key, title, predicate, unit in rules:
        value = evidence.get(key)
        valid = fresh and (key != "cpu_percent" or cpu_fresh) and isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) and value >= 0 and (not key.endswith("percent") or value <= 100)
        if not valid:
            results.append(check(title, "Немає даних", "Немає свіжого підтвердженого сигналу від незалежного експортера."))
            continue
        failed = predicate(value)
        # No exporter-provided free text is persisted or forwarded to Telegram.
        detail = f"{value:g} {unit}; джерело: незалежний експортер; {(cpu_observed if key == 'cpu_percent' else observed).isoformat()}"
        results.append(check(title, "Попередження" if failed else "OK", detail))
        metrics[key] = value
        if key == "cpu_percent":
            metrics["cpu_observed_at"] = cpu_observed.isoformat()
        signals.append((key, title, detail, failed))
    running = evidence.get('containers_running')
    unhealthy = evidence.get('containers_unhealthy')
    title = 'Контейнери Docker'
    if fresh and all(type(n) is int and 0 <= n <= 8 for n in (running, unhealthy)):
        failed = running != 8 or unhealthy > 0
        detail = f'Працюють: {running}/8; нездорові: {unhealthy}; {observed.isoformat()}'
        metrics.update(containers_running=running, containers_unhealthy=unhealthy)
        results.append(check(title, 'Попередження' if failed else 'OK', detail))
        signals.append(('container_health', title, detail, failed))
    else:
        results.append(check(title, 'Немає даних', 'Немає свіжих даних про стан контейнерів.'))
    return results, metrics, signals


def cpu_persistent(snapshot):
    """Page only on three distinct high host samples collected about a minute apart."""
    from common.models import MonitorSnapshot
    rows = [(snapshot.created_at, snapshot.metrics.get("cpu_percent"), snapshot.metrics.get("cpu_observed_at"))]
    rows.extend(MonitorSnapshot.objects.filter(created_at__lt=snapshot.created_at)
                .order_by("-created_at", "-id")
                .values_list("created_at", "metrics__cpu_percent", "metrics__cpu_observed_at")[:2])
    if len(rows) != 3:
        return False
    times = []
    for collected, value, stamp in rows:
        if (not isinstance(value, (int, float)) or isinstance(value, bool)
                or not math.isfinite(value) or not 90 < value <= 100 or not isinstance(stamp, str)):
            return False
        try:
            observed = parse_datetime(stamp)
        except (TypeError, ValueError, OverflowError):
            return False
        if (observed is None or not timezone.is_aware(observed)
                or not timedelta(0) <= collected - observed <= timedelta(minutes=3)):
            return False
        times.append((collected, observed))
    return all(timedelta(seconds=45) <= newer[0] - older[0] <= timedelta(seconds=90)
               and timedelta(seconds=45) <= newer[1] - older[1] <= timedelta(seconds=90)
               for newer, older in zip(times, times[1:]))


def collect():
    checks = list(dependencies())
    evidence, metrics, signals = evidence_checks(read_evidence())
    dependency_checks = list(checks)
    checks.extend(evidence)
    try:
        depth, age, retries = queue_metrics(client())
        metrics.update(queue_depth=depth, queue_oldest_seconds=age, queue_retries=retries)
        detail = f'Очікують: {depth}; вік голови черги: {age if age is not None else "невідомо"} с; повтори за 5 хв: {retries}'
        status = 'Немає даних' if age is None else 'Попередження' if age > 120 else 'OK'
        checks.append(check('Черга Celery', status, detail))
        if age is not None:
            signals.append(('queue_oldest_seconds', 'Черга Celery', detail, age > 120))
    except Exception as exc:
        checks.append(check('Черга Celery', 'Немає даних', type(exc).__name__))
    try:
        from dashboard import payment_watch
        watch = payment_watch.collect()
        metrics['payment_watch'] = watch
        for kind, label in payment_watch.LABELS.items():
            count = len(watch[kind + '_ids'])
            checks.append(check(label, 'Попередження' if count else 'OK' if watch['complete'] else 'Немає даних',
                                f'{count} випадків; у поточній вибірці; /payment-watch/?kind={kind}'))
    except Exception as exc:
        checks.append(check('Черга оплат і доступу', 'Немає даних', type(exc).__name__))
    for item in dependency_checks:
        if item["status"] in ("OK", "Помилка", "Попередження"):
            signals.append(("dependency:" + item["label"], item["label"], item["detail"], item["status"] != "OK"))
    try:
        window = read_window()
        metrics.update(window)
        count = window["requests"]
        error = window["error_percent"]
        checks.append(check("Технічні помилки PWA (5 хв)", "Попередження" if count >= 100 and error > 2 else "OK" if count else "Немає даних", f"Запитів: {count}; 5xx: {window['errors']}; частка: {error if error is not None else 'невідомо'}%"))
        if count >= 100:
            signals.append(("pwa-errors", "Технічні помилки PWA", f"{window['errors']}/{count} запитів за 5 завершених хвилин", error > 2))
        p95 = window["p95_ms_upper_bound"]
        checks.append(check("Затримка PWA p95", "Немає даних" if not count else "Попередження" if p95 is None or p95 > 2000 else "OK", f"Верхня межа гістограми: {p95 if p95 is not None else '>10000 або немає вибірки'} мс; n={count}; лише серверний час."))
        if count >= 100:
            signals.append(("pwa-latency", "Затримка PWA", f"p95 верхня межа: {p95 if p95 is not None else '>10000'} мс; n={count}", p95 is None or p95 > 2000))
        checks.append(check("Помилки JavaScript", "Попередження" if window["js_errors"] else "Немає даних", f"За 5 хв: {window['js_errors']}; відсутність подій не підтверджує справність клієнта."))
    except Exception as exc:
        checks.append(check("Телеметрія PWA", "Немає даних", type(exc).__name__))
    snapshot = store_snapshot(checks, metrics)
    for key, title, detail, failed in signals:
        if key == "cpu_percent" and failed and not cpu_persistent(snapshot):
            continue
        transition(key, title, detail, failed=failed)
    from common.models import MonitorSnapshot, MonitorOutbox
    MonitorSnapshot.objects.filter(created_at__lt=timezone.now() - timedelta(days=31)).delete()
    MonitorOutbox.objects.filter(sent_at__lt=timezone.now() - timedelta(days=31)).delete()
    return snapshot.pk
