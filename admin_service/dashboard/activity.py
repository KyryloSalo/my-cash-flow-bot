"""Privacy-minimal activity aggregates. Never store paths, payloads or financial content."""
from datetime import timedelta
from decimal import Decimal, InvalidOperation
import logging
import re
from django.core.cache import cache
from django.db.models import Count, F, Max, Min, Q, Sum
from django.template.response import TemplateResponse
from django.utils import timezone
from dashboard.models import ActivityDay, ActivityOverview, AIUsage
from users.models import TelegramUser
from users.traffic import funnel_excluded_telegram_ids

FEATURES = frozenset({'open', 'text', 'voice', 'photo', 'dashboard', 'accounts', 'debts', 'investments', 'transaction_confirmed'})
logger = logging.getLogger(__name__)


def eligible_users():
    from users.traffic import production_canary_exclusion_q
    return TelegramUser.objects.exclude(tg_user_id__in=funnel_excluded_telegram_ids()).exclude(admin_state__is_test_user=True).exclude(production_canary_exclusion_q())


def record_activity(user, *, feature='open', success=True, at=None):
    if feature not in FEATURES:
        raise ValueError('Unsupported feature')
    if not eligible_users().filter(pk=user.pk).exists():
        return False
    now = at or timezone.now()
    row, _ = ActivityDay.objects.get_or_create(user=user, day=timezone.localdate(now), feature=feature,
        defaults={'first_seen': now, 'last_seen': now})
    values = {'last_seen': now, 'successes' if success else 'failures': F('successes' if success else 'failures') + 1}
    ActivityDay.objects.filter(pk=row.pk).update(**values)
    return True


def ingest_ai_usage(*, event_key, channel, tariff, provider, cost, currency='USD', provider_cost=None,
                    input_tokens=None, output_tokens=None, at=None):
    if channel not in {'text', 'voice', 'photo', 'other'}:
        raise ValueError('Unsupported channel')
    for value, size in [(event_key,128),(tariff,32),(provider,32)]:
        if not isinstance(value,str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9:._-]{0,'+str(size-1)+'}', value):
            raise ValueError('Invalid telemetry dimension')
    if not re.fullmatch('[A-Z]{3}', currency):
        raise ValueError('Invalid currency')
    for amount in [cost, provider_cost]:
        if amount is not None and (not Decimal(str(amount)).is_finite() or Decimal(str(amount)) < 0):
            raise ValueError('Invalid cost')
    for tokens in [input_tokens, output_tokens]:
        if tokens is not None and (not isinstance(tokens,int) or isinstance(tokens,bool) or tokens < 0):
            raise ValueError('Invalid token count')
    defaults = dict(channel=channel, tariff=tariff, provider=provider, cost=cost, currency=currency,
                    provider_cost=provider_cost, input_tokens=input_tokens, output_tokens=output_tokens,
                    recorded_at=at or timezone.now())
    row, created = AIUsage.objects.get_or_create(event_key=event_key, defaults=defaults)
    if not created and any(str(getattr(row,k)) != str(v) for k,v in defaults.items() if k != 'recorded_at' and v is not None):
        raise ValueError('Telemetry idempotency conflict')
    return row, created


def ai_report(*, start=None, end=None):
    end = end or timezone.now()
    start = start or end-timedelta(days=30)
    return list(AIUsage.objects.filter(recorded_at__gte=start, recorded_at__lt=end).values(
        'provider','channel','tariff','currency').annotate(calls=Count('id'),
        unknown_costs=Count('id',filter=Q(cost__isnull=True)),
        unreconciled=Count('id',filter=Q(provider_cost__isnull=True)),
        cost=Sum('cost'), provider_cost=Sum('provider_cost')).order_by('provider','channel','tariff','currency')[:200])


def recognition_report(*, end):
    labels = {'text': 'Текст', 'voice': 'Голос', 'photo': 'Фото'}
    rows = AIUsage.objects.filter(recorded_at__gte=end-timedelta(days=30), recorded_at__lt=end,
                                  parsed__isnull=False, channel__in=labels).values('channel').annotate(
        attempts=Count('pk'), parsed_count=Count('pk', filter=Q(parsed=True)),
        corrected_count=Count('pk', filter=Q(corrected=True)),
        confirmed_count=Count('pk', filter=Q(confirmed=True))).order_by('channel')
    return [dict(channel=row['channel'], label=labels[row['channel']], attempts=row['attempts'],
                 parsed=row['parsed_count'], corrected=row['corrected_count'], confirmed=row['confirmed_count'])
            for row in rows]


def retention_report(*, now=None):
    from django.db.models import OuterRef, Subquery, Exists, ExpressionWrapper, DateField, Value
    today = timezone.localdate(now or timezone.now())
    useful = ActivityDay.objects.filter(user__in=eligible_users(), successes__gt=0, feature='transaction_confirmed')
    first = useful.filter(user_id=OuterRef('user_id')).order_by('day').values('day')[:1]
    result = []
    for days in (1, 7, 30):
        cohort = useful.annotate(cohort=Subquery(first)).filter(day=F('cohort'), day__lt=today-timedelta(days=days))
        target = ExpressionWrapper(OuterRef('cohort')+Value(timedelta(days=days)), output_field=DateField())
        returned = useful.filter(user_id=OuterRef('user_id'), day=target)
        counts = cohort.annotate(returned=Exists(returned)).aggregate(
            denominator=Count('user',distinct=True), numerator=Count('user',distinct=True,filter=Q(returned=True)))
        counts.update(day=days, percent=round(counts['numerator']*100/counts['denominator'],1) if counts['denominator'] else None)
        result.append(counts)
    return result


def _cash_by_currency(payments, start, end):
    from django.db import connections
    if connections[payments.db].vendor == 'postgresql':
        from dashboard.cash_aggregate import as_summary, grouped_cash
        [(_, currencies)] = grouped_cash(payments, [(start, end)])
        for row in currencies:
            yield row['unit'], as_summary(row, [row])
        return
    from itertools import groupby
    from django.db.models.functions import Trim
    from dashboard.services import _cash_summary, cash_events
    events = cash_events(payments, start, end).order_by(Trim('currency')).iterator(chunk_size=500)
    for currency, group in groupby(events, key=lambda p: p.currency.strip()):
        yield currency, _cash_summary(group, start, end)


def business_report(*, now=None):
    from dashboard.services import reporting_payments
    from dashboard.recurring import current_subscriptions, recurring_report
    now = now or timezone.now()
    start = now-timedelta(days=30)
    payments = reporting_payments()
    cash = []
    incomplete_refunds = 0
    for currency, totals in _cash_by_currency(payments, start, now):
        incomplete_refunds += totals['incomplete_refunds']
        if not totals['reason'] and not (totals['gross'] or totals['refunds']):
            continue
        row = {key: totals[key].get(currency, Decimal(0)) if totals[key] is not None else None
               for key in ('gross', 'refunds', 'net')}
        payers = totals['payer_count']
        row.update(currency=currency, payers=payers, arppu_30d=row['gross']/payers if payers else None)
        cash.append(row)
    subscriptions = current_subscriptions(now)
    return {'cash':cash, 'payment_attempts':list(payments.filter(created_at__gte=start,created_at__lt=now).values('kind','status').annotate(count=Count('pk')).order_by('kind','status')[:64]),
        'trial':subscriptions.filter(status='trial',expires_at__gt=now).values('user').distinct().count(),
        'forecast':list(subscriptions.filter(auto_renew=True,next_charge_at__gte=now,next_charge_at__lt=now+timedelta(days=30)).values('currency').annotate(
            scheduled_7d=Sum('amount',filter=Q(next_charge_at__lt=now+timedelta(days=7))),scheduled_30d=Sum('amount'),
            unknown_amounts=Count('pk',filter=Q(amount__isnull=True))).order_by('currency')[:32]),
        **recurring_report(now),
        'note':'Надходження за датою оплати, без ручних підтверджень. Повні повернення за датою успішної обробки. ARPPU — валові надходження на платника. Прогноз не гарантує дохід.',
        'refunds_unknown_date':incomplete_refunds}


def acquisition_report(*, now=None):
    from dashboard.people import registration_report
    from miniapp.models import FunnelEvent
    from django.db.models import OuterRef, Subquery, Exists
    now = now or timezone.now()
    events = FunnelEvent.objects.filter(acquisition_session__user__in=eligible_users(),
        acquisition_session__canary_owned=False).exclude(acquisition_session__automation_status='automated')
    paid = events.filter(event_name='payment_success',source='server',recorded_at__lt=now)
    first_paid = paid.filter(acquisition_session__user_id=OuterRef('acquisition_session__user_id')).order_by('recorded_at','pk').values('recorded_at')[:1]
    people = paid.annotate(first_paid=Subquery(first_paid)).filter(recorded_at=F('first_paid'),recorded_at__lte=now-timedelta(hours=24),recorded_at__gte=now-timedelta(days=30))
    person_events = events.filter(acquisition_session__user_id=OuterRef('acquisition_session__user_id'))
    window = person_events.filter(recorded_at__gte=OuterRef('first_paid'),recorded_at__lt=OuterRef('first_paid')+timedelta(hours=24))
    people = people.annotate(prior=Exists(person_events.filter(event_name='standalone_launch',recorded_at__lt=OuterRef('first_paid'))),
        installed=Exists(window.filter(event_name='standalone_launch')),
        educated=Exists(window.filter(event_name='install_education_view')),
        activated=Exists(window.filter(event_name='first_transaction_confirmed',source='server')))
    report = people.aggregate(mature_paid_people=Count('acquisition_session__user',distinct=True),
        previously_standalone=Count('acquisition_session__user',distinct=True,filter=Q(prior=True)),
        education_24h=Count('acquisition_session__user',distinct=True,filter=Q(prior=False,educated=True)),
        standalone_24h=Count('acquisition_session__user',distinct=True,filter=Q(prior=False,installed=True)),
        first_action_24h=Count('acquisition_session__user',distinct=True,filter=Q(activated=True)))
    report['channels'] = list(people.values('acquisition_session__utm_source','acquisition_session__platform','first_partner_link_id').annotate(people=Count('acquisition_session__user',distinct=True)).order_by('-people')[:50])
    report['note'] = 'Когорта: перший зафіксований payment_success, 30 днів, завершені 24 год; сигнал не доводить фактичний доступ. Запуск з іконки не є вимогою активації. Відсутність сигналу не доводить відсутності встановлення. Незв’язані сесії невідомі.'
    report['people'] = registration_report(now)
    return report


def publish_overview():
    """Refresh only the indexed last hour, outside the web request."""
    from django.db import transaction

    now = timezone.now()
    counts = ActivityDay.objects.filter(
        last_seen__gte=now-timedelta(hours=1), last_seen__lte=now, user__in=eligible_users(),
    ).aggregate(
        online_5m=Count('user', distinct=True, filter=Q(last_seen__gte=now-timedelta(minutes=5))),
        online_60m=Count('user', distinct=True),
    )
    with transaction.atomic():
        # A slow previous tick must not overwrite a newer publication.
        current, created = ActivityOverview.objects.select_for_update().get_or_create(
            pk=1, defaults={'generated_at': now, **counts},
        )
        if not created and current.generated_at < now:
            ActivityOverview.objects.filter(pk=1).update(generated_at=now, **counts)


def read_overview():
    row = ActivityOverview.objects.filter(pk=1).values('generated_at', 'online_5m', 'online_60m').first()
    if row is None:
        return {'state': 'pending'}
    if not timedelta(0) <= timezone.now()-row['generated_at'] <= timedelta(seconds=120):
        return {'state': 'stale', 'generated_at': row['generated_at']}
    return {'state': 'fresh', **row}


def summary(*, use_cache=True, detailed=True):
    if not detailed:
        return read_overview()
    key = 'dashboard:activity:v3:detail:' + timezone.localdate().isoformat()
    if use_cache:
        stored = cache.get(key)
        if stored is not None:
            return stored
    now = timezone.now()
    today = timezone.localdate(now)
    qs = ActivityDay.objects.filter(user__in=eligible_users())
    result = qs.aggregate(collecting_since=Min('day'), online_5m=Count('user', distinct=True,filter=Q(last_seen__gte=now-timedelta(minutes=5))),
        online_60m=Count('user',distinct=True,filter=Q(last_seen__gte=now-timedelta(minutes=60))),
        dau=Count('user',distinct=True,filter=Q(day=today)),
        wau=Count('user',distinct=True,filter=Q(day__gte=today-timedelta(days=6))),
        mau=Count('user',distinct=True,filter=Q(day__gte=today-timedelta(days=29))))
    result['days'] = list(qs.filter(day__gte=today-timedelta(days=29)).values('day').annotate(people=Count('user',distinct=True)).order_by('day'))
    result['features'] = list(qs.filter(day__gte=today-timedelta(days=29)).values('feature').annotate(people=Count('user',distinct=True),successes=Sum('successes'),failures=Sum('failures')).order_by('feature'))
    last = qs.values('user').annotate(last=Max('day'))
    result['inactive_7d'] = last.filter(last__lt=today-timedelta(days=6)).count()
    result['inactive_30d'] = last.filter(last__lt=today-timedelta(days=29)).count()
    result['generated_at'] = now
    result['recognition'] = recognition_report(end=now)
    result.update(retention=retention_report(now=now), acquisition=acquisition_report(now=now), business=business_report(now=now))
    result.update(retention_note='Повернення D1/7/30 потребує завершених когорт; історія до початку збору невідома.', ai=ai_report(end=now))
    if use_cache:
        cache.set(key, result, 60)
    return result


class ActivityMiddleware:
    def __init__(self,get_response):
        self.get_response = get_response

    def __call__(self,request):
        response = self.get_response(request)
        # Match real routes, not a nonexistent state endpoint or arbitrary URLs.
        route = getattr(request, 'resolver_match', None)
        name = route.url_name if route and route.app_name == 'miniapp' else None
        visits = {'index':'open', 'bootstrap':'open', 'dashboard-entry':'dashboard',
                  'accounts':'accounts', 'debts':'debts', 'investments':'investments'}
        if request.method == 'GET' and response.status_code == 200 and name in visits:
            try:
                from miniapp.auth import (
                    MiniAppSessionError, PRODUCTION_CANARY_AUTH_MODE, SESSION_AUTH_MODE_KEY, get_session_user,
                )
                if request.session.get(SESSION_AUTH_MODE_KEY) != PRODUCTION_CANARY_AUTH_MODE:
                    try:
                        user = get_session_user(request)
                    except MiniAppSessionError:
                        # Public shell visits and expired sessions are not outages.
                        return response
                    record_activity(user, feature=visits[name])
            except Exception:
                logger.warning('Activity collection unavailable', exc_info=False)
        return response


def record_ai_call(user, *, channel, event_key):
    """A server invocation signal, not a billing receipt or successful parse."""
    from django.db import transaction
    try:
        with transaction.atomic():
            if not eligible_users().filter(pk=user.pk).exists():
                return
            ingest_ai_usage(event_key=event_key, channel=channel, tariff='unknown',
                            provider='unknown', cost=None)
    except Exception:
        logger.warning('AI invocation collection unavailable', exc_info=False)


def analytics(request):
    if not request.user.is_active or not request.user.is_superuser:
        from django.core.exceptions import PermissionDenied
        raise PermissionDenied
    from common.admin_site import admin_site
    request.current_app = admin_site.name
    return TemplateResponse(request,'dashboard/analytics.html',{
        **admin_site.each_context(request),'title':'Продукт і аналітика','activity':summary()})
