"""First actual access per person; payment, registration and activation have different clocks."""
import logging
from collections import Counter, defaultdict
from datetime import timedelta

from django.db import transaction
from django.db.models import Exists, F, OuterRef, Subquery
from django.db.models.functions import TruncDate
from django.utils import timezone

from dashboard.activity import eligible_users
from dashboard.models import ActivityDay, FirstAccess
from miniapp.models import DurableRegistrationAttribution, FunnelEvent

logger = logging.getLogger(__name__)
SOURCES = {'paid':'Оплата', 'partner':'Партнерський період', 'trial':'Пробний період', 'family':'Сімейний доступ'}


@transaction.atomic
def record_grant(user_id, source, *, at):
    if source not in SOURCES or not eligible_users().filter(pk=user_id).exists():
        return
    _, created = FirstAccess.objects.get_or_create(user_id=user_id, defaults={'granted_at':at, 'source':source})
    if not created:
        FirstAccess.objects.filter(user_id=user_id, granted_at__gt=at).update(granted_at=at, source=source)


def track_access(user_id, source, *, access=None):
    """Check the authoritative entitlement, isolate telemetry failures from billing and invitations."""
    try:
        with transaction.atomic():
            if access is None:
                from miniapp.services import resolve_access
                access = resolve_access(eligible_users().get(pk=user_id))
            if access['mode'] != 'active':
                return
            if access['access_scope'] == 'family_full':
                source = 'family'
            elif source == 'family' or access['access_scope'] != 'personal_full':
                return
            elif source in ('trial', 'partner') and access['subscription_status'] != 'trial':
                return
            elif source == 'paid' and access['subscription_status'] not in ('paid', 'active'):
                return
            record_grant(user_id, source, at=timezone.now())
    except Exception:
        logger.warning('First access measurement unavailable', exc_info=False)


def registration_report(now):
    registration = FunnelEvent.objects.filter(pk=OuterRef('source_event_id'),
        acquisition_session__user_id=OuterRef('user_id'), source='server', event_name='registration_completed')

    events = FunnelEvent.objects.filter(acquisition_session__user_id=OuterRef('user_id'),
        acquisition_session__canary_owned=False).exclude(acquisition_session__automation_status='automated')
    first = events.filter(event_name='first_transaction_confirmed', source='server').order_by('recorded_at')
    registrations = DurableRegistrationAttribution.objects.filter(user__in=eligible_users(),
        registered_at__gte=now-timedelta(days=30), registered_at__lt=now).exclude(
            Exists(registration.filter(acquisition_session__canary_owned=True))
        ).exclude(Exists(registration.filter(acquisition_session__automation_status='automated'))).annotate(
        channel=Subquery(registration.values('acquisition_session__utm_source')[:1]),
        platform=Subquery(registration.values('acquisition_session__platform')[:1]),
        grant=F('user__first_access__granted_at'),
        source=F('user__first_access__source'), action=Subquery(first.values('recorded_at')[:1]),
    )
    useful = ActivityDay.objects.filter(user_id=OuterRef('user_id'), successes__gt=0,
                                        feature='transaction_confirmed')
    windows = (1, 7)
    for days in windows:
        registrations = registrations.annotate(return_day=TruncDate('action') + timedelta(days=days))
        registrations = registrations.annotate(**{
            f'returned_d{days}': Exists(useful.filter(day=OuterRef('return_day'))),
        })
    rows = registrations.values('registered_at', 'channel', 'platform', 'partner_link_id',
                                'grant', 'source', 'action', 'returned_d1', 'returned_d7').order_by()
    empty = Counter(registered=0, granted=0, mature=0, activated=0, eligible_d1=0, returned_d1=0,
                    eligible_d7=0, returned_d7=0)
    today = timezone.localdate(now)
    totals = empty.copy()
    groups = defaultdict(empty.copy)
    for r in rows.iterator(chunk_size=500):
        grant, action = r['grant'], r['action']
        granted = grant is not None and r['registered_at'] <= grant < now
        mature = granted and grant <= now-timedelta(hours=24)
        activated = mature and action is not None and grant <= action < grant+timedelta(hours=24)
        counts = dict(registered=1, granted=int(granted), mature=int(mature), activated=int(activated))
        for days in windows:
            eligible = activated and timezone.localdate(action) + timedelta(days=days) < today
            counts[f'eligible_d{days}'] = int(eligible)
            counts[f'returned_d{days}'] = int(eligible and r[f'returned_d{days}'])
        key = (r['channel'], r['platform'], r['partner_link_id'], r['source'] if granted else None)
        groups[key].update(counts)
        totals.update(counts)
    channels = [dict(channel=c, platform=p, partner_id=partner, source=s, label=SOURCES.get(s, 'Не зафіксовано'), **values)
                for (c,p,partner,s),values in sorted(groups.items(), key=lambda item:-item[1]['registered'])[:50]]
    return dict(totals, channels=channels, group_count=len(groups))
