"""Current personal entitlement by signup day, not a history of past entitlements."""
from django.db import connections
from django.db.models import F
from django.utils import timezone

from dashboard.cash_aggregate import _RECEIPT_TIME
from dashboard.paid_period import period_captures


def _compile(rows):
    return rows.query.get_compiler(using=rows.db).as_sql()


def grouped_segments(users, subscriptions, payments, now, period):
    """One row per segment/day plus one outside bucket per segment, never per person."""
    people, uargs = _compile(users.order_by().values(person=F('pk'), joined=F('created_at')))
    # Pick the latest non-synthetic row *before* testing validity. A newer
    # cancellation/expiry must not resurrect an older paid subscription.
    latest, sargs = _compile(subscriptions.order_by('user_id', '-created_at', '-pk').distinct('user_id').values(
        'status', 'source', 'started_at', 'expires_at', 'payment_id', sid=F('pk'), owner_id=F('user_id')))
    # Reuse the recurring report's scoped, same-owner, latest capture selection.
    # Only scalar evidence for the exceptional pre-grant capture path is needed.
    captures, pargs = _compile(period_captures(payments, subscriptions, now).values(
        'paid_at', 'provider_payment_id', 'effect_days', 'effect_granted', 'effect_start',
        'effect_payment', 'effect_source', 'effect_status', linked_id=F('subscription_id')))
    lo, hi = (period['start_at'], period['end_at']) if period else (now, now)
    sql = '''
        WITH people AS (''' + people + '''), latest AS (''' + latest + '''),
        captures AS (''' + captures + '''),
        classified AS (
            SELECT CASE WHEN u.joined >= %s AND u.joined < %s
                        THEN (u.joined AT TIME ZONE %s)::date END AS signup_day,
                CASE WHEN s.started_at > %s THEN 'free'
                     WHEN s.status = 'lifetime' THEN 'granted'
                     WHEN s.expires_at IS NULL OR s.expires_at <= %s THEN 'free'
                     WHEN s.status = 'trial' THEN 'trial'
                     WHEN s.status NOT IN ('active', 'paid', 'manual', 'cancelled') THEN 'free'
                     WHEN s.status = 'manual' OR s.source <> 'payment' OR s.started_at IS NULL THEN 'granted'
                     WHEN p.paid_at >= s.started_at THEN 'paid'
                     WHEN s.payment_id <> '' AND s.payment_id = p.provider_payment_id
                          AND p.effect_payment = to_jsonb(s.payment_id)
                          AND p.effect_source = '"payment"'::jsonb
                          AND p.effect_status IN ('"active"'::jsonb, '"paid"'::jsonb)
                          AND jsonb_typeof(p.effect_days) = 'number'
                          AND p.effect_days::text ~ '^[1-9][0-9]*$'
                          AND CASE WHEN (p.effect_start #>> '{}') ~ %s
                                    AND pg_input_is_valid(p.effect_start #>> '{}', 'timestamptz')
                                   THEN (p.effect_start #>> '{}')::timestamptz END = s.started_at
                          AND CASE WHEN (p.effect_granted #>> '{}') ~ %s
                                    AND pg_input_is_valid(p.effect_granted #>> '{}', 'timestamptz')
                                   THEN (p.effect_granted #>> '{}')::timestamptz END BETWEEN s.started_at AND %s
                     THEN 'paid' ELSE 'granted' END AS segment
            FROM people u LEFT JOIN latest s ON s.owner_id = u.person
            LEFT JOIN captures p ON p.linked_id = s.sid
        )
        SELECT segment, signup_day, count(*) FROM classified GROUP BY segment, signup_day
    '''
    args = (*uargs, *sargs, *pargs, lo, hi, timezone.get_current_timezone_name(), now, now,
            _RECEIPT_TIME, _RECEIPT_TIME, now)
    with connections[users.db].cursor() as cursor:
        cursor.execute(sql, args)
        return list(cursor)
