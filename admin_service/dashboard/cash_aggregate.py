"""PostgreSQL cash report. Only per-currency rows and distinct counts leave the DB."""
from django.db import connections
from django.db.models import F
from django.db.models.fields.json import KeyTextTransform

from subscriptions.models import Payment


# Accept the canonical aware receipts emitted by billing._serialize_datetime.
# Reject PostgreSQL's relative date keywords, naive dates and normalised 24:00.
_RECEIPT_TIME = (
    r'^[0-9]{4}-[0-9]{2}-[0-9]{2}[T ]([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]'
    r'([.][0-9]{1,6})?(Z|[+-][0-9]{2}:[0-5][0-9])$'
)


def statement(payments, windows):
    """Keep the caller's exact ORM exclusions. No interpolated data or request identifiers."""
    request = KeyTextTransform('refund_request', F('raw_payload'))
    source = payments.filter(status__in=[Payment.Status.PAID, Payment.Status.REFUNDED,
                                         Payment.Status.MANUAL_CONFIRMED]).order_by().values(
        'status', 'kind', 'paid_at', 'amount', 'currency', person=F('user_id'),
        refund_status=KeyTextTransform('status', request),
        refund_processed_at=KeyTextTransform('processed_at', request),
    )
    sql, params = source.query.get_compiler(using=source.db).as_sql()
    periods = ', '.join(['(%s::int, %s::timestamptz, %s::timestamptz)'] * len(windows))
    bounds = [item for i, (start, end) in enumerate(windows) for item in (i, start, end)]
    # GROUPING SETS counts the same payer only once across currencies. The total
    # group is used for counts/validity only; never expose a mixed currency sum.
    query = '''
        WITH scoped AS (''' + sql + '''),
        periods (period_no, lo, hi) AS (VALUES ''' + periods + '''),
        dated AS MATERIALIZED (
            SELECT person, kind, amount, paid_at, btrim(currency, E' \\t\\n\\r\\f' || chr(11)) AS unit,
                   status <> 'manual_confirmed' AS captured,
                   status = 'refunded' OR coalesce(refund_status = 'success', false) AS has_refund,
                   CASE WHEN refund_status = 'success' AND refund_processed_at ~ %s
                            AND pg_input_is_valid(refund_processed_at, 'timestamptz')
                        THEN refund_processed_at::timestamptz END AS refund_at
            FROM scoped
            WHERE (paid_at >= %s AND paid_at < %s) OR status = 'refunded' OR refund_status = 'success'
               OR paid_at IS NULL OR amount <= 0 OR currency ~ '^[[:space:]]*$'
        ), events AS (
            SELECT period_no, unit, person, amount, kind, captured,
                   paid_at >= lo AND paid_at < hi AND captured AS received,
                   paid_at >= lo AND paid_at < hi AND NOT captured AS manual,
                   refund_at >= lo AND refund_at < hi AS returned,
                   paid_at IS NULL OR amount <= 0 OR unit = '' AS bad_payment,
                   has_refund AND (refund_at IS NULL OR amount <= 0 OR unit = '') AS bad_refund
            FROM dated CROSS JOIN periods
            WHERE (paid_at >= lo AND paid_at < hi) OR (refund_at >= lo AND refund_at < hi)
               OR paid_at IS NULL OR amount <= 0 OR unit = '' OR (has_refund AND refund_at IS NULL)
        )
        SELECT period_no, unit, grouping(unit) AS is_total,
               bool_or(bad_payment AND captured) AS bad_capture,
               bool_or(bad_payment AND NOT captured) AS bad_manual,
               count(*) FILTER (WHERE bad_refund) AS incomplete_refunds,
               count(*) FILTER (WHERE received) AS capture_count,
               count(*) FILTER (WHERE returned) AS refund_count,
               count(DISTINCT person) FILTER (WHERE received) AS payer_count,
               count(DISTINCT person) FILTER (WHERE received AND kind = 'bind') AS bind_payers,
               count(DISTINCT person) FILTER (WHERE received AND kind IN ('renewal','retry')) AS recurring_payers,
               count(DISTINCT person) FILTER (WHERE received AND kind NOT IN ('bind','renewal','retry')) AS other_payers,
               sum(amount) FILTER (WHERE received) AS gross,
               sum(amount) FILTER (WHERE returned) AS refunds,
               sum(amount) FILTER (WHERE manual) AS manual_confirmed,
               sum(amount) FILTER (WHERE received AND kind = 'bind') AS bind_cash,
               sum(amount) FILTER (WHERE received AND kind IN ('renewal','retry')) AS recurring_cash,
               sum(amount) FILTER (WHERE received AND kind NOT IN ('bind','renewal','retry')) AS other_cash
        FROM events GROUP BY GROUPING SETS ((period_no, unit), (period_no))
        ORDER BY period_no, unit
    '''
    return query, (*params, *bounds, _RECEIPT_TIME, min(w[0] for w in windows), max(w[1] for w in windows))


def grouped_cash(payments, windows):
    sql, params = statement(payments, windows)
    result = [({}, []) for _ in windows]
    with connections[payments.db].cursor() as cursor:
        cursor.execute(sql, params)
        names = [column[0] for column in cursor.description]
        for values in cursor:
            row = dict(zip(names, values, strict=True))
            totals, currencies = result[row['period_no']]
            if row['is_total']:
                totals.update({k: v for k, v in row.items() if k.endswith(('_count', '_payers'))
                               or k in ('incomplete_refunds', 'bad_capture', 'bad_manual')})
            else:
                currencies.append(row)
    return result


def as_summary(totals, currencies):
    from dashboard.services import _cash_summary
    from decimal import Decimal

    # The empty and unavailable shapes are shared with the row-based reference.
    result = _cash_summary([], None, None)
    if not totals:
        return result
    for name in ('capture_count', 'payer_count', 'bind_payers', 'recurring_payers',
                 'other_payers', 'incomplete_refunds', 'refund_count'):
        result[name] = totals[name]
    for name in ('gross', 'refunds', 'manual_confirmed', 'bind_cash', 'recurring_cash', 'other_cash'):
        result[name] = {row['unit']: row[name] for row in currencies if row[name] is not None}
    result['net'] = {unit: result['gross'].get(unit, Decimal(0)) - result['refunds'].get(unit, Decimal(0))
                     for unit in sorted(result['gross'].keys() | result['refunds'].keys())}
    if totals['bad_capture']:
        for key in ('gross', 'capture_count', 'payer_count', 'bind_payers', 'recurring_payers',
                    'other_payers', 'bind_cash', 'recurring_cash', 'other_cash', 'net'):
            result[key] = None
    if totals['incomplete_refunds']:
        result['refunds'] = result['refund_count'] = result['net'] = None
    if totals['bad_manual']:
        result['manual_confirmed'] = None
    if result['net'] is None or totals['bad_manual']:
        result['reason'] = _cash_summary(None, None, None)['reason']
    return result
