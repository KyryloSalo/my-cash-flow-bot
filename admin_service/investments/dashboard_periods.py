"""Compact, read-only period inputs for the remaining FIFO lots (not tax P&L)."""
from calendar import monthrange
from collections import defaultdict
from datetime import date, timedelta
from decimal import Decimal, localcontext

from .engine import PRECISION


PERIODS = {'1': (1, 0), '7': (7, 0), '30': (0, 1), '90': (0, 3)}
KEY = ('account_id', 'instrument_id', 'currency')


def period_start(end, days, months):
    if not months:
        return end - timedelta(days=days)
    year, month = divmod(end.year * 12 + end.month - 1 - months, 12)
    return date(year, month + 1, min(end.day, monthrange(year, month + 1)[1]))


def dashboard_periods(projection, end):
    """Bucket remaining (not originally purchased) quantities, without exposing all lots.

    Prior lots use the period-start market mark. Later lots use their remaining
    native acquisition cost. Transfers preserve the original holding's age.
    """
    end = date.fromisoformat(end)
    starts = {period: period_start(end, *window).isoformat() for period, window in PERIODS.items()}
    splits = {}
    for event in projection.get('events', ()):
        if event['kind'] in {'split', 'reverse_split'} and event['trade_date'] <= end.isoformat():
            asset = str(event['instrument_id'])
            splits[asset] = max(splits.get(asset, ''), event['trade_date'])
    periods = {period: {'start': start, 'positions': {}} for period, start in starts.items()}
    with localcontext() as context:
        context.prec = PRECISION
        for period, start in starts.items():
            buckets = defaultdict(lambda: [Decimal(0), Decimal(0)])
            for lot in projection.get('replay', {}).get('lots', ()):
                key = '|'.join(str(lot[field]) for field in KEY)
                bucket = buckets[key]
                if lot['acquired_date'] <= start:
                    bucket[0] += Decimal(lot['quantity'])
                    continue
                cost = lot['cost_currency']
                foreign_fee = any(code != lot['currency'] and Decimal(amount)
                                  for code, amount in lot['fee_costs'].items())
                if cost is None or foreign_fee or lot['acquired_date'] > end.isoformat():
                    bucket[1] = None
                elif bucket[1] is not None:
                    bucket[1] += Decimal(cost)
            periods[period]['positions'] = {
                key: {'opening_quantity': format(quantity, 'f'),
                      'new_cost': format(cost, 'f') if cost is not None else None}
                for key, (quantity, cost) in buckets.items()
            }
    return {'windows': periods, 'split_dates': splits}
