"""Small, closed set of drill-downs. Never replace the ModelAdmin's restricted queryset."""
from datetime import date, timedelta
from urllib.parse import urlencode

from django.contrib import admin
from django.db.models import Q
from django.db.models.functions import Coalesce
from django.urls import reverse
from django.utils import timezone


# Labels also identify the active filter on a destination list.
SCOPES = {
    'signup': ('users_telegramuser', 'Нові користувачі'),
    'seen': ('users_telegramuser', 'Останній візит'),
    'onboarded': ('users_telegramuser', 'Завершили налаштування'),
    'capture': ('subscriptions_payment', 'Успішні оплати, включно з поверненими'),
    'bind': ('subscriptions_payment', 'Прив’язки'),
    'recurring': ('subscriptions_payment', 'Продовження й повторні оплати'),
    'manual': ('subscriptions_payment', 'Ручні підтвердження'),
    'failed': ('subscriptions_payment', 'Збої оплат'),
    'delivery': ('broadcasts_broadcastrecipient', 'Проблеми доставки'),
    'onboarding': ('bot_events_botevent', 'Помилки онбордингу'),
    'parse': ('bot_events_botevent', 'Помилки розпізнавання'),
    'bot': ('bot_events_botevent', 'Помилки бота'),
    'recovered': ('subscriptions_trialrecoveryrecipient', 'Відновлені користувачі'),
}


def link(key, period, include_test_users):
    name = SCOPES[key][0]
    value = ':'.join((key, str(period['start_date']), str(period['end_date']), str(int(include_test_users))))
    return reverse(f'admin:{name}_changelist') + '?' + urlencode({'overview': value})


def in_window(qs, key, start, end):
    from dashboard.services import SUCCESS_PAYMENT_STATUSES, Payment, recovered_recipient_queryset

    if key == 'failed':
        return qs.annotate(effective_at=Coalesce('paid_at', 'created_at')).filter(
            effective_at__gte=start, effective_at__lt=end, status__in=[Payment.Status.FAILED, Payment.Status.REJECTED])
    if key == 'recovered':
        return recovered_recipient_queryset(qs).filter(converted_at__gte=start, converted_at__lt=end)
    if key == 'seen':
        return qs.filter(last_seen_at__gte=start, last_seen_at__lt=end)
    if key in ('capture', 'bind', 'recurring', 'manual'):
        qs = qs.filter(paid_at__gte=start, paid_at__lt=end)
        if key == 'manual':
            return qs.filter(status=Payment.Status.MANUAL_CONFIRMED)
        qs = qs.filter(status__in=SUCCESS_PAYMENT_STATUSES)
        if key == 'bind':
            return qs.filter(kind=Payment.Kind.BIND)
        if key == 'recurring':
            return qs.filter(kind__in=[Payment.Kind.RENEWAL, Payment.Kind.RETRY])
        return qs
    conditions = {
        'delivery': Q(status__in=['failed', 'blocked']), 'bot': Q(success=False),
        'onboarding': Q(event_type='onboarding_failed'), 'parse': Q(event_type='parse_error'),
        'signup': Q(), 'onboarded': Q(onboarding_completed=True),
    }
    return qs.filter(conditions[key], created_at__gte=start, created_at__lt=end)


class OverviewFilter(admin.SimpleListFilter):
    title = 'Вибірка з огляду'
    parameter_name = 'overview'

    def lookups(self, request, model_admin):
        value = request.GET.get(self.parameter_name, '')
        key = value.partition(':')[0]
        if key not in SCOPES or SCOPES[key][0] != model_admin.model._meta.label_lower.replace('.', '_'):
            return ()
        try:
            _, first, last, tests = value.split(':')
            first, last = date.fromisoformat(first), date.fromisoformat(last)
            if tests not in ('0', '1') or last > timezone.localdate() or not 0 <= (last-first).days < 366:
                return ()
        except ValueError:
            return ()
        self.window = (key, first, last, tests == '1')
        scope = 'з тестовими' if tests == '1' else 'без тестових'
        return [(value, f'{SCOPES[key][1]}: {first} – {last}, {scope}')]

    def queryset(self, request, queryset):
        from dashboard.services import (_exclude_reporting_canaries, _exclude_synthetic_canary_payments,
                                        _exclude_test_users, _start_of_day, Payment, TelegramUser)
        key, first, last, tests = self.window
        prefix = '' if queryset.model is TelegramUser else 'user__'
        qs = _exclude_test_users(queryset, prefix=prefix, include_test_users=tests)
        if queryset.model is Payment:
            qs = _exclude_synthetic_canary_payments(qs)
        else:
            qs = _exclude_reporting_canaries(qs, prefix=prefix)
        return in_window(qs, key, _start_of_day(first), _start_of_day(last + timedelta(days=1)))


QUEUE_NAMES = {'open': 'Без відповіді', 'unassigned': 'Не призначено'}


def cases(qs, kind):
    from django.db.models import OuterRef, Subquery, Case, When, Value
    from support.models import SupportMessage
    from dashboard.services import _exclude_reporting_canaries, _exclude_test_users

    qs = _exclude_reporting_canaries(_exclude_test_users(qs, prefix='user__', include_test_users=False),
                                     prefix='user__').filter(status__in=['new', 'in_progress'])
    if kind == 'unassigned':
        qs = qs.filter(assigned_admin__isnull=True)
    else:
        messages = SupportMessage.objects.filter(case_id=OuterRef('pk'), sender_type__in=('admin', 'user'))
        qs = qs.annotate(last_sender=Subquery(messages.order_by('-created_at', '-pk').values('sender_type')[:1]))
        qs = qs.exclude(last_sender='admin')
    return qs.order_by(Case(When(priority='urgent', then=Value(0)), When(priority='high', then=Value(1)),
                            When(priority='normal', then=Value(2)), default=Value(3)), 'created_at', 'pk')


class SupportQueue(admin.SimpleListFilter):
    title = 'Потребує дії'
    parameter_name = 'queue'

    def lookups(self, request, model_admin):
        return tuple(QUEUE_NAMES.items())

    def queryset(self, request, queryset):
        return cases(queryset, self.value()) if self.value() in QUEUE_NAMES else queryset


def queues():
    from support.models import SupportCase
    from django.db.models import Count, Min
    url = reverse('admin:support_supportcase_changelist')
    return [dict(label=label, url=url+'?queue='+key,
                 **cases(SupportCase.objects.all(), key).aggregate(count=Count('pk'), oldest=Min('created_at')))
            for key, label in QUEUE_NAMES.items()]


def deliveries(users, broadcasts, period):
    from django.db.models import Count
    from miniapp.models import PushDelivery
    push = PushDelivery.objects.filter(notification__tg_user_id__in=users.values('pk'))
    result = []
    for channel, source in [('Telegram · розсилки', broadcasts), ('PWA push', push)]:
        counts = dict(source.filter(created_at__gte=period['start_at'], created_at__lt=period['end_at'])
                      .order_by().values_list('status').annotate(n=Count('pk')))
        result.append({'channel': channel, 'pending': counts.get('pending', 0), 'sent': counts.get('sent', 0),
                       'failed': counts.get('failed', 0), 'blocked': counts.get('blocked', 0)+counts.get('gone', 0),
                       'unknown': counts.get('uncertain', 0), 'skipped': counts.get('skipped', 0)})
    return result
