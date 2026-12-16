"""Offline normalized provider receipts. No credentials or provider network access."""
from decimal import Decimal, InvalidOperation
import re
from django.db import transaction
from dashboard.models import AIUsage


@transaction.atomic
def reconcile_receipts(receipts):
    if not isinstance(receipts, list) or len(receipts) > 10000:
        raise ValueError('Expected at most 10000 receipts')
    changed = 0
    allowed = {'event_key', 'provider', 'currency', 'provider_cost', 'input_tokens', 'output_tokens'}
    for receipt in receipts:
        if not isinstance(receipt, dict):
            raise ValueError('Invalid receipt fields')
        receipt = dict(receipt)
        if 'request_ids' in receipt:
            from hashlib import sha256
            import json
            ids = receipt.pop('request_ids')
            if 'event_key' in receipt or not isinstance(ids, list) or not 1 <= len(ids) <= 100 or any(not isinstance(v, str) or not 1 <= len(v) <= 256 for v in ids):
                raise ValueError('Invalid provider request IDs')
            receipt['event_key'] = str(receipt.get('provider','')) + ':' + sha256(json.dumps(sorted(ids),separators=(',',':')).encode('utf-8')).hexdigest()
        if set(receipt)-allowed or not {'event_key', 'provider', 'currency', 'provider_cost'} <= set(receipt):
            raise ValueError('Invalid receipt fields')
        for key, limit in [('event_key',128),('provider',32)]:
            if not isinstance(receipt[key], str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9:._-]{0,'+str(limit-1)+'}',receipt[key]):
                raise ValueError('Invalid receipt identifier')
        if not isinstance(receipt['currency'],str) or not re.fullmatch('[A-Z]{3}',receipt['currency']):
            raise ValueError('Invalid currency')
        try:
            amount = Decimal(str(receipt['provider_cost']))
            if not amount.is_finite() or amount < 0 or amount >= Decimal('100000000') or amount != amount.quantize(Decimal('.00000001')):
                raise ValueError('Invalid receipt cost')
        except (InvalidOperation, TypeError):
            raise ValueError('Invalid receipt cost') from None
        for key in ('input_tokens','output_tokens'):
            if key in receipt and (type(receipt[key]) is not int or not 0 <= receipt[key] <= 2147483647):
                raise ValueError('Invalid token count')
        row = AIUsage.objects.select_for_update().filter(event_key=receipt['event_key']).first()
        if row is None:
            raise ValueError('Unmatched receipt; invocation must exist')
        if row.provider != receipt['provider'] or row.currency != receipt['currency']:
            raise ValueError('Receipt dimensions conflict')
        updates = {'provider_cost':amount, **{k:receipt[k] for k in ('input_tokens','output_tokens') if k in receipt}}
        dirty = []
        for key, value in updates.items():
            previous = getattr(row,key)
            if previous is not None and previous != value:
                raise ValueError('Receipt conflicts with recorded facts')
            if previous is None:
                setattr(row,key,value)
                dirty.append(key)
        if dirty:
            row.save(update_fields=dirty)
            changed += 1
    return changed
