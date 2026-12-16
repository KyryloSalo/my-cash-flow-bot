"""Read-only evidence shared by the overview and recurring revenue."""
from datetime import datetime

from django.db.models import F, Q
from django.utils import timezone

from subscriptions.models import Payment, Subscription


# Project individual scalars, never the webhook payload or billing comments.
_FIELDS = {'days': 'days', 'granted': 'granted_at', 'start': 'after__started_at',
           'payment': 'after__payment_id', 'source': 'after__source', 'status': 'after__status'}


def period_captures(payments, subscriptions, now, *, with_subscription=False):
    # An earlier capture can qualify only for the exact payment that granted access.
    extra = ()
    if with_subscription:
        payments = payments.select_related('subscription')
        extra = tuple('subscription__' + field for field in (
            'user_id', 'source', 'started_at', 'payment_id', 'currency', 'amount'))
    return payments.filter(
        status=Payment.Status.PAID, kind__in=(Payment.Kind.RENEWAL, Payment.Kind.RETRY),
        paid_at__lte=now, amount__gt=0, subscription_id__in=subscriptions.values('pk'),
        user_id=F('subscription__user_id'),
    ).exclude(Q(canary_owned=True) | Q(provider='canary')).filter(
        Q(paid_at__gte=F('subscription__started_at')) |
        (Q(provider_payment_id=F('subscription__payment_id')) & ~Q(provider_payment_id=''))
    ).annotate(**{'effect_' + name: F('raw_payload__entitlement_effect__' + path)
                  for name, path in _FIELDS.items()}).only(
        'subscription_id', 'user_id', 'status', 'kind', 'amount', 'paid_at',
        'provider_payment_id', 'currency', 'provider', 'canary_owned', *extra,
    ).order_by('subscription_id', '-paid_at', '-pk').distinct('subscription_id')


def _effect(payment):
    if hasattr(payment, 'effect_days'):
        return {key: getattr(payment, 'effect_' + key) for key in _FIELDS}
    payload = payment.raw_payload
    effect = payload.get('entitlement_effect') if isinstance(payload, dict) else None
    if not isinstance(effect, dict) or not isinstance(effect.get('after'), dict):
        return {}
    after = effect['after']
    return {'days': effect.get('days'), 'granted': effect.get('granted_at'),
            'start': after.get('started_at'), 'payment': after.get('payment_id'),
            'source': after.get('source'), 'status': after.get('status')}


def confirms_period(sub, payment, now):
    if not (sub.pk is not None and payment.subscription_id == sub.pk and payment.user_id == sub.user_id
            and sub.source == Subscription.Source.PAYMENT and payment.status == Payment.Status.PAID
            and payment.kind in (Payment.Kind.RENEWAL, Payment.Kind.RETRY) and payment.amount > 0
            and not getattr(payment, 'canary_owned', False) and getattr(payment, 'provider', '') != 'canary'
            and sub.started_at and payment.paid_at and payment.paid_at <= now):
        return False
    if payment.paid_at >= sub.started_at:
        return True
    proof = _effect(payment)
    if not (sub.payment_id and sub.payment_id == payment.provider_payment_id == proof.get('payment')
            and proof.get('source') == Subscription.Source.PAYMENT
            and proof.get('status') in (Subscription.Status.ACTIVE, Subscription.Status.PAID)
            and type(proof.get('days')) is int and proof['days'] > 0):
        return False
    try:
        granted = datetime.fromisoformat(proof['granted'])
        start = datetime.fromisoformat(proof['start'])
        return timezone.is_aware(granted) and start == sub.started_at and start <= granted <= now
    except (TypeError, ValueError, OverflowError):
        return False
