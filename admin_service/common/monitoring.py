"""Read-only dashboard contract. Only background jobs may probe dependencies."""
from datetime import timedelta
from django.db import transaction
from django.utils import timezone
from common.models import MonitorIncident, MonitorSnapshot, MonitorOutbox


@transaction.atomic
def transition(key, title, detail, *, failed):
    """One durable event per state transition; callers supply aggregate-only text."""
    incident, created = MonitorIncident.objects.select_for_update().get_or_create(
        key=key, defaults={"title": title[:160], "detail": detail[:500], "resolved_at": None if failed else timezone.now()})
    if created and not failed:
        return
    if not created:
        if failed == (incident.resolved_at is None):
            return
        if failed:
            incident.generation += 1
            incident.opened_at = timezone.now()
            incident.resolved_at = None
        else:
            incident.resolved_at = timezone.now()
        incident.detail = detail[:500]
        incident.save()
    state = "open" if failed else "recovered"
    label = "Інцидент" if failed else "Відновлено"
    MonitorOutbox.objects.get_or_create(key=f"{key}:{incident.generation}:{state}", defaults={
        "incident_key": key,
        "text": f"{label}: {title[:160]}\n{detail[:500]}\n{timezone.localtime():%d.%m.%Y %H:%M %Z}\nСистема: /healthcheck/",
    })

MAX_CHECKS = 40


def daily_digest():
    current = overview()
    key = f"daily:{timezone.localdate().isoformat()}"
    return MonitorOutbox.objects.get_or_create(key=key, defaults={"text": f"Щоденний стан системи: {current['status']}\nОновлено: {current['updated_at'] or 'Немає даних'}\nВідкриті інциденти (до 20): {len(current['incidents'])}\n" + "\n".join(f"{c['label']}: {c['status']}" for c in current["checks"])})[0]


def _deliver_fallback(event, url):
    """Only aggregate text and a stable id; no chat IDs, exceptions or provider URLs."""
    import json
    from urllib.parse import urlsplit
    from urllib.request import HTTPRedirectHandler, Request, build_opener

    class NoRedirect(HTTPRedirectHandler):
        def redirect_request(self, *args, **kwargs):
            return None

    try:
        target = urlsplit(url)
        if target.scheme != 'https' or not target.hostname or target.username or target.password:
            return False
        payload = {'id': event.key, 'text': event.text, 'observed_at': event.created_at.isoformat()}
        request = Request(url, data=json.dumps(payload).encode(), headers={
            'Content-Type': 'application/json', 'Idempotency-Key': f'vydno-monitor-{event.pk}',
        }, method='POST')
        with build_opener(NoRedirect()).open(request, timeout=4) as response:
            return 200 <= response.status < 300
    except Exception:
        return False


def deliver_outbox(limit=20):
    """Background-only, at-least-once delivery using the existing admin channel.

    Per-event row locks serialize consumers. A provider accepting a message before
    a process crash can still cause a duplicate; Telegram has no idempotency key.
    Failures remain pending with bounded exponential backoff, never marked sent.
    """
    from django.conf import settings
    from common.telegram import send_telegram_message
    from admin_notifications.models import AdminNotificationLog
    from django.db.models import Exists, OuterRef, Q
    recipients = settings.ADMIN_TELEGRAM_IDS if settings.TELEGRAM_BOT_TOKEN else []
    fallback = settings.MONITOR_FALLBACK_WEBHOOK
    if not settings.ADMIN_NOTIFICATIONS_ENABLED or not (recipients or fallback):
        return 0
    # A delayed or failed opening event must not be overtaken by its recovery.
    pending = MonitorOutbox.objects.filter(sent_at__isnull=True)
    older = pending.filter(incident_key=OuterRef('incident_key'), pk__lt=OuterRef('pk'))
    ids = list(pending.filter(Q(incident_key='') | ~Exists(older), next_attempt_at__lte=timezone.now())
               .order_by('pk').values_list('id', flat=True)[:min(limit, 20)])
    sent = 0
    for pk in ids:
        with transaction.atomic():
            event = MonitorOutbox.objects.select_for_update().get(pk=pk)
            if event.sent_at or event.next_attempt_at > timezone.now():
                continue
            event.attempts += 1
            for chat_id in recipients:
                chat_id = int(chat_id)
                if chat_id in event.delivered_chat_ids:
                    continue
                log = AdminNotificationLog.objects.create(event_type="monitor_digest" if event.key.startswith("daily:") else "monitor_incident", telegram_chat_id=chat_id, payload={"monitor_event": event.key})
                try:
                    send_telegram_message(bot_token=settings.TELEGRAM_BOT_TOKEN, chat_id=chat_id, text=event.text, parse_mode=None)
                except Exception as exc:
                    event.last_error = type(exc).__name__[:100]
                    log.status = AdminNotificationLog.Status.FAILED
                    log.error_message = event.last_error
                else:
                    event.delivered_chat_ids.append(chat_id)
                    log.status = AdminNotificationLog.Status.SENT
                    log.sent_at = timezone.now()
                log.save()
            if recipients and all(int(c) in event.delivered_chat_ids for c in recipients):
                event.sent_via = 'telegram'
            elif fallback and _deliver_fallback(event, fallback):
                event.sent_via = 'webhook'
            elif fallback:
                event.last_error = 'FallbackUnavailable'
            if event.sent_via:
                event.sent_at = timezone.now()
                event.last_error = ""
                sent += 1
            event.next_attempt_at = timezone.now() + timedelta(seconds=min(3600, 30 * (2 ** min(event.attempts, 7))))
            event.save()
    return sent

SNAPSHOT_MAX_AGE = timedelta(minutes=3)


def store_snapshot(checks, metrics=None):
    bounded = [{"label": str(c["label"])[:100], "status": str(c["status"])[:40], "detail": str(c["detail"])[:500]} for c in checks[:MAX_CHECKS]]
    return MonitorSnapshot.objects.create(checks=bounded, metrics=metrics or {})


def trend(window="1h"):
    """One bounded SQL aggregation; no snapshot or payment objects materialized."""
    from django.db.models import Avg, FloatField, Value
    from django.db.models.functions import Cast, TruncMinute, TruncHour, TruncDay, NullIf
    from django.db.models.fields.json import KeyTextTransform
    periods = {"1h": (timedelta(hours=1), TruncMinute, 60), "24h": (timedelta(hours=24), TruncHour, 24), "7d": (timedelta(days=7), TruncDay, 7), "30d": (timedelta(days=30), TruncDay, 30)}
    duration, truncation, limit = periods.get(window, periods["1h"])
    fields = ("disk_free_percent", "cpu_percent", "ram_used_percent", "requests", "errors", "p95_ms_upper_bound")
    # Averages of p95 histogram bounds are explicitly trend estimates, not a
    # recomputed percentile over the larger window.
    aggregates = {name: Avg(Cast(NullIf(KeyTextTransform(name, "metrics"), Value("null")), FloatField())) for name in fields}
    return list(MonitorSnapshot.objects.filter(created_at__gte=timezone.now() - duration).order_by().annotate(bucket=truncation("created_at")).values("bucket").annotate(**aggregates).order_by("bucket")[:limit])


def overview():
    snapshot = MonitorSnapshot.objects.only("created_at", "checks").first()
    incidents = [{"title": i.title, "detail": i.detail, "url": "/healthcheck/"} for i in MonitorIncident.objects.filter(resolved_at__isnull=True).order_by("opened_at")[:20]]
    result = {"status": "Немає даних", "updated_at": None, "incidents": incidents, "checks": []}
    if snapshot is None:
        return result
    checks = snapshot.checks[:MAX_CHECKS]
    if timezone.now() - snapshot.created_at > SNAPSHOT_MAX_AGE:
        result.update(status="Застарілі дані", updated_at=snapshot.created_at, checks=[dict(c, status="Застарілі дані") for c in checks])
        return result
    statuses = {c["status"] for c in checks}
    status = "Помилка" if "Помилка" in statuses else "Попередження" if "Попередження" in statuses else "Немає даних" if (not checks or "Немає даних" in statuses) else "OK"
    result.update(status=status, updated_at=snapshot.created_at, checks=checks)
    return result
