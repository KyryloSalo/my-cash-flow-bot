"""Owner-level run rate and immutable daily opening cohorts. No billing mutations."""
from datetime import timedelta
from decimal import Decimal

from django.db import transaction
from django.db.models import Count, Exists, F, OuterRef, Subquery, Q
from django.utils import timezone

from dashboard.activity import eligible_users
from dashboard.models import RecurringMember, RecurringSnapshot
from dashboard.paid_period import confirms_period, period_captures
from subscriptions.models import Payment, Subscription


def current_subscriptions(now):
    latest = Subscription.objects.filter(user_id=OuterRef('user_id'), canary_owned=False).order_by('-created_at', '-pk')
    return Subscription.objects.filter(user__in=eligible_users(), pk=Subquery(latest.values('pk')[:1]),
                                       started_at__lte=now, expires_at__gt=now).exclude(provider='canary')


def paid_owners(now):
    subs = current_subscriptions(now).filter(auto_renew=True,
        status__in=(Subscription.Status.ACTIVE, Subscription.Status.PAID), source=Subscription.Source.PAYMENT,
    )
    rows = period_captures(Payment.objects.all(), subs, now, with_subscription=True).annotate(
        plan_days=F('subscription__plan_ref__duration_days'))
    for payment in rows.iterator(chunk_size=500):
        sub = payment.subscription
        if not confirms_period(sub, payment, now):
            continue
        owner, currency, amount, paid_currency = sub.user_id, sub.currency, sub.amount, payment.currency
        days = payment.plan_days if payment.effect_days is None else payment.effect_days
        monthly = None
        if (type(days) is int and days > 0 and amount and amount > 0 and currency.strip()
                and currency.strip() == paid_currency.strip()):
            monthly = amount * 30 / days
        yield owner, currency.strip(), monthly


@transaction.atomic
def capture_snapshot(*, now=None):
    now = now or timezone.now()
    day = timezone.localdate(now)
    snapshot, created = RecurringSnapshot.objects.get_or_create(day=day, defaults={
        'captured_at': now, 'population': lambda: eligible_users().filter(created_at__lte=now).count()})
    if created:
        RecurringMember.objects.bulk_create((RecurringMember(snapshot=snapshot, owner_id=owner,
            currency=currency, monthly=monthly) for owner, currency, monthly in paid_owners(now)), batch_size=500)
        RecurringSnapshot.objects.filter(day__lt=day-timedelta(days=62)).delete()
    return snapshot


def churn_between(opening, closing):
    if not opening or not closing:
        return None
    # A currency switch does not lose the customer. Attribute losses to the opening currency.
    retained = closing.members.filter(owner_id=OuterRef('owner_id'))
    rows = opening.members.annotate(retained=Exists(retained)).values('currency').annotate(
        opening=Count('pk'), lost=Count('pk', filter=Q(retained=False)))
    return {r['currency']: {'opening':r['opening'], 'lost':r['lost'],
            'percent':round(Decimal(100)*r['lost']/r['opening'], 2)} for r in rows}


def recurring_report(now):
    population = eligible_users().filter(created_at__lte=now).count()
    mrr = {}
    for _, currency, monthly in paid_owners(now):
        total = mrr.get(currency, Decimal(0))
        mrr[currency] = total + monthly if total is not None and monthly is not None else None
    arpu = {c: total / population if total is not None and population else None for c, total in mrr.items()}
    today = timezone.localdate(now)
    start = today - timedelta(days=30)
    snapshots = {s.day:s for s in RecurringSnapshot.objects.filter(day__in=(start, today), captured_at__lte=now)}
    churn = churn_between(snapshots.get(start), snapshots.get(today))
    rows = [{'currency':c, 'mrr':mrr.get(c, 0), 'arpu':arpu.get(c, 0 if population else None),
             'churn':(churn or {}).get(c)} for c in sorted(set(mrr) | set(churn or {}))]
    return {'mrr':mrr, 'arpu':arpu, 'population':population, 'churn':churn, 'recurring':rows,
            'opening':snapshots.get(start), 'closing':snapshots.get(today)}
