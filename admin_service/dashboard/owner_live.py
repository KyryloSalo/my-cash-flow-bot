"""Read-only, bounded owner telemetry presentation. No probes and no invented samples."""
from datetime import timedelta
from math import isfinite


def number(value, maximum=None):
    return (isinstance(value, (int, float)) and not isinstance(value, bool)
            and isfinite(value) and value >= 0 and (maximum is None or value <= maximum))


def present(snapshot, history, *, now):
    observed = snapshot['created_at'] if snapshot else None
    fresh = observed is not None and timedelta(0) <= now-observed <= timedelta(minutes=3)
    state = 'fresh' if fresh else 'stale' if observed else 'missing'
    metrics = snapshot.get('metrics', {}) if snapshot else {}
    checks = {c['label']: c for c in snapshot.get('checks', [])} if snapshot else {}
    resources = []
    for key, label, invert in [('cpu_percent', 'CPU', False), ('ram_used_percent', 'RAM', False),
                               ('disk_free_percent', 'Диск', True)]:
        value = metrics.get(key)
        valid = number(value, 100)
        used = 100-value if valid and invert else value
        segments, segment, samples = [], [], 0
        rows = history[:60]
        for index, row in enumerate(rows):
            raw = row.get(key)
            if not number(raw, 100):
                if segment:
                    segments.append(' '.join(segment))
                    segment = []
                continue
            y = 100-raw if invert else raw
            x = (row['bucket'] - (now-timedelta(hours=1))).total_seconds() / 3600 * 240
            if segment and index and row['bucket']-rows[index-1]['bucket'] > timedelta(minutes=2):
                segments.append(' '.join(segment))
                segment = []
            segment.append(f'{max(0, min(240, x)):.1f},{56-y*.48:.1f}')
            samples += 1
        if segment:
            segments.append(' '.join(segment))
        resources.append(dict(key=key, label=label, value=f'{used:g}%' if valid else '—',
                              detail='зайнято' if invert else 'використання',
                              segments=segments, samples=samples,
                              tone='unknown' if not fresh or not valid else 'warning' if used > 85 else 'ok'))
    services = []
    for label, names in [('Docker', ['Контейнери Docker']),
                         ('PostgreSQL', ['База даних']), ('Redis', ['Redis']),
                         ('Черга', ['Черга Celery']), ('Бот', ['Бот', 'Telegram bot']),
                         ('PWA', ['Зовнішня доступність PWA'])]:
        item = next((checks[n] for n in names if n in checks), {})
        status = item.get('status', 'Немає даних') if fresh else 'Застарілі дані' if observed else 'Немає даних'
        services.append(dict(label=label, status=status,
                             tone={'OK': 'ok', 'Помилка': 'failed', 'Попередження': 'warning'}.get(status, 'unknown'),
                             detail=item.get('detail', 'Немає підтвердженого сигналу')))
    uptime = metrics.get('uptime_seconds')
    uptime = f'{int(uptime)//86400} д {int(uptime)%86400//3600} год' if number(uptime) else '—'
    return dict(state=state, label={'fresh': 'Свіжий знімок', 'stale': 'Застарілі дані', 'missing': 'Немає даних'}[state],
                observed_at=observed, resources=resources, services=services, uptime=uptime,
                queue_depth=metrics.get('queue_depth') if number(metrics.get('queue_depth')) else None)


def build_owner_live():
    from django.utils import timezone
    from common.models import MonitorSnapshot
    from common.monitoring import trend
    snapshot = MonitorSnapshot.objects.values('created_at', 'metrics', 'checks').first()
    return present(snapshot, trend('1h'), now=timezone.now())
