"""Bounded background payment/access reconciliation; HTTP only reads snapshots."""
from datetime import timedelta

from django.db import transaction
from django.db.models import Q
from django.core.exceptions import PermissionDenied
from django.template.response import TemplateResponse
from django.urls import reverse
from django.utils import timezone

MAX_ROWS = 200
MAX_AGE = timedelta(minutes=3)
LABELS = {'missing': 'Оплата без доступу понад 5 хв', 'delayed': 'Обробка оплати понад 5 хв'}


def _paid_page(new, now):
    """One keyset page under collect's incident locks and transaction."""
    from common.models import PaymentSweep

    cursor = PaymentSweep.objects.filter(pk=1).first()
    started = cursor.started_at if cursor else now
    paid = new.filter(status='paid', amount__gt=0).select_related('user').defer('raw_payload')
    # Keep the lower bound fixed until even the oldest capture has had a turn.
    cutoff = started - timedelta(minutes=5)
    page = paid.filter(paid_at__gte=started-timedelta(hours=24), paid_at__lte=cutoff)
    if cursor:
        page = page.filter(Q(paid_at__lt=cursor.before_paid_at) |
                           Q(paid_at=cursor.before_paid_at, pk__lt=cursor.before_payment_id))
    rows = list(page.order_by('-paid_at', '-pk')[:MAX_ROWS + 1])
    if len(rows) > MAX_ROWS:
        last = rows[MAX_ROWS - 1]
        PaymentSweep.objects.update_or_create(pk=1, defaults={
            'started_at': started, 'before_paid_at': last.paid_at, 'before_payment_id': last.pk,
        })
        return rows[:MAX_ROWS], False, started
    if cursor:
        cursor.delete()
        # Use spare slots for newly mature payments. Overflow cannot clear an
        # incident; the next sweep starts at the head with a new time boundary.
        arrivals = paid.filter(paid_at__gt=cutoff, paid_at__lte=now-timedelta(minutes=5),
                               paid_at__gte=now-timedelta(hours=24))
        rows.extend(arrivals.order_by('-paid_at', '-pk')[:MAX_ROWS + 1 - len(rows)])
    return rows[:MAX_ROWS], len(rows) <= MAX_ROWS, started


@transaction.atomic
def collect():
    from common.models import WatchedPayment, MonitorIncident
    from common.monitoring import transition
    from dashboard.services import (_exclude_test_users, _exclude_reporting_canaries,
                                    _exclude_synthetic_canary_payments)
    from subscriptions.models import Payment
    from miniapp.services import resolve_access

    # Serialize scheduled and manual collectors, even before any members exist.
    for kind, label in LABELS.items():
        MonitorIncident.objects.select_for_update().get_or_create(
            key='payment-watch:' + kind, defaults={'title': label, 'resolved_at': timezone.now()})
    now = timezone.now()
    qs = _exclude_synthetic_canary_payments(_exclude_reporting_canaries(
        _exclude_test_users(Payment.objects.all(), prefix='user__', include_test_users=False), prefix='user__'))
    recent = now - timedelta(hours=24)
    cutoff = now - timedelta(minutes=5)
    # The window is for discovery only. Recheck older cases fairly, without
    # materializing an unbounded list or declaring missing evidence resolved.
    watched = list(WatchedPayment.objects.order_by('checked_at', 'pk')
                   .values_list('pk', 'kind')[:MAX_ROWS + 1])
    previous = dict(watched[:MAX_ROWS])
    known = qs.filter(pk__in=previous).select_related('user').in_bulk()
    new = qs.exclude(pk__in=WatchedPayment.objects.values('pk'))
    captures, paid_complete, started = _paid_page(new, now)
    processing = new.filter(status='processing', created_at__gte=recent, created_at__lte=cutoff,
                            provider_modified_at__gte=recent, provider_modified_at__lte=now,
                            provider='monobank', provider_payment_id__isnull=False).exclude(provider_payment_id='')
    delayed = list(processing.order_by('created_at', 'pk').values_list('pk', flat=True)[:MAX_ROWS + 1])
    complete = (paid_complete and len(delayed) <= MAX_ROWS and len(watched) <= MAX_ROWS
                and len(previous) == len(known))
    pending = {pk: 'delayed' for pk in delayed[:MAX_ROWS]}
    for pk, row in known.items():
        if row.status in ('paid', 'manual_confirmed') and row.paid_at and row.paid_at <= now:
            captures.append(row)
        elif row.status not in ('failed', 'rejected', 'refunded'):
            pending[pk] = previous[pk]
    access = {}
    for row in captures:
        if row.user_id not in access:
            access[row.user_id] = resolve_access(row.user).get('mode')
        mode = access[row.user_id]
        if mode not in ('active', 'blocked', 'grace_read_only'):
            raise ValueError('Unknown access evidence')
        if mode != 'active':
            pending[row.pk] = 'missing'
    WatchedPayment.objects.filter(pk__in=known.keys()-pending.keys()).delete()
    WatchedPayment.objects.filter(pk__in=previous.keys()-known.keys()).update(checked_at=now)
    WatchedPayment.objects.bulk_create(
        [WatchedPayment(payment_id=pk, kind=kind, checked_at=now) for pk, kind in pending.items()],
        update_conflicts=True, update_fields=['kind', 'checked_at'], unique_fields=['payment_id'])
    result = {'updated_at': now.isoformat(), 'sweep_started_at': started.isoformat()}
    for kind in LABELS:
        ids = sorted(pk for pk, value in pending.items() if value == kind)
        result[kind + '_ids'] = ids[:MAX_ROWS]
        complete = complete and len(ids) <= MAX_ROWS
    result['complete'] = complete
    for kind, label in LABELS.items():
        count = len(result[kind + '_ids'])
        if count or complete:
            transition('payment-watch:' + kind, label,
                       f'{count} у вибірці; поріг 5 хв; черга: /payment-watch/?kind={kind}', failed=bool(count))
    return result


def snapshot():
    from common.models import MonitorSnapshot
    row = MonitorSnapshot.objects.only('created_at', 'metrics').first()
    if row is None or not timedelta(0) <= timezone.now() - row.created_at <= MAX_AGE:
        return None
    value = row.metrics.get('payment_watch')
    return value if isinstance(value, dict) else None


def summary():
    return _counts(snapshot())


def _counts(data):
    return {'missing': len(data['missing_ids']) if data and data['complete'] else None,
            'delayed': len(data['delayed_ids']) if data and data['complete'] else None,
            'updated_at': data['updated_at'] if data else None}


def view(request):
    if not request.user.is_active or not request.user.is_superuser:
        raise PermissionDenied
    from common.admin_site import admin_site
    kind = request.GET.get('kind', 'missing')
    if kind not in LABELS:
        kind = 'missing'
    data = snapshot()
    rows = []
    if data:
        # Snapshot membership is exact: never silently substitute today's query.
        from subscriptions.models import Payment
        model_admin = admin_site._registry[Payment]
        if not model_admin.has_view_permission(request):
            raise PermissionDenied
        qs = model_admin.get_queryset(request).filter(pk__in=data[kind + '_ids']).select_related(None).only(
            'pk', 'user_id', 'status', 'paid_at', 'created_at', 'amount', 'currency')
        rows = [{'id': p.pk, 'user_id': p.user_id, 'status': p.status, 'paid_at': p.paid_at,
                 'created_at': p.created_at, 'amount': p.amount, 'currency': p.currency,
                 'url': reverse('admin:subscriptions_payment_change', args=[p.pk])} for p in qs]
    response = TemplateResponse(request, 'dashboard/payment_watch.html', {
        **admin_site.each_context(request), 'title': LABELS[kind], 'rows': rows, 'watch': data,
        'summary': _counts(data), 'kind': kind})
    response['Cache-Control'] = 'private, no-store'
    return response
