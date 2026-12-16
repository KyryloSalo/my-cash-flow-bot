"""Match a validated draft to a server-issued attempt without collecting its content."""
import json
import logging
from decimal import Decimal

from django.db import transaction
from django.utils.crypto import salted_hmac
from django.utils import timezone

from dashboard.models import AIUsage

logger = logging.getLogger(__name__)
_SESSION = 'dashboard_recognition_v1'
_FIELDS = ('kind', 'amount', 'currency', 'account_id', 'category_id', 'transaction_date', 'comment', 'receipt_items')


def _digest(attempt, item, fields, values):
    data = []
    for key in fields:
        value = values.get(key)
        if key == 'amount' and value is not None:
            value = format(Decimal(str(value)), '.2f')
        elif key == 'receipt_items':
            from miniapp.services import _normalize_receipt_review
            value = _normalize_receipt_review(value)
        else:
            value = str(value or '').strip()
        data.append((key, value))
    packed = json.dumps([attempt, item, data], sort_keys=True, separators=(',', ':'))
    return salted_hmac('dashboard.recognition.v1', packed, algorithm='sha256').hexdigest()


def remember(session, user, attempt, row, suggestion):
    # Keep only short-lived MACs in the existing session, never in analytics.
    if suggestion.get('mode') not in ('transaction', 'batch'):
        return
    batch = suggestion.get('batch_id') or ''
    items = suggestion.get('items', []) if batch else [{'id': '', 'suggestion': suggestion}]
    baselines = {}
    for item in items:
        source = item['suggestion']
        fields = [k for k in _FIELDS if source.get(k) not in (None, '', [])
                  and k not in (source.get('missing_fields') or [])]
        key = str(item['id'])
        baselines[key] = [fields, _digest(attempt, key, fields, source)]
    now = int(timezone.now().timestamp())
    recent = {k: v for k, v in session.get(_SESSION, {}).items() if v['until'] > now}
    recent[attempt] = dict(actor=user.pk, row=row.pk, batch=batch, items=baselines, until=now+3600)
    session[_SESSION] = dict(list(recent.items())[-8:])


def link_draft(session, user, entry):
    try:
        attempt = entry.get('recognition_attempt_id')
        context = entry.get('ai_image_batch') or {}
        baseline = session.get(_SESSION, {}).get(attempt)
        if not baseline or baseline['actor'] != user.pk or baseline['until'] <= timezone.now().timestamp():
            return
        if baseline['batch'] != context.get('batch_id', ''):
            return
        item = context.get('item_id', '')
        fields, original = baseline['items'][item]
        draft = entry['draft']
        values = dict(draft, amount=draft.get('amount_value'), receipt_items=draft.get('receipt_review'))
        entry['recognition_usage'] = baseline['row']
        if _digest(attempt, item, fields, values) != original:
            _mark(baseline['row'], corrected=True)
    except Exception:
        logger.warning('Recognition draft observation unavailable')


def confirmed(entry):
    if entry.get('recognition_usage'):
        _mark(entry['recognition_usage'], confirmed=True)


def _mark(pk, **flags):
    try:
        with transaction.atomic():
            AIUsage.objects.filter(pk=pk, parsed=True).update(**flags)
    except Exception:
        logger.warning('Recognition outcome unavailable')
