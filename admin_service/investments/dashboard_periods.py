"""Compact, read-only period inputs for the remaining FIFO lots (not tax P&L)."""
from calendar import monthrange
from collections import defaultdict
from datetime import date, timedelta
from decimal import Decimal, localcontext

from .engine import PRECISION, position_lots_on


PERIODS = {'1': (1, 0), '7': (7, 0), '30': (0, 1), '90': (0, 3)}
PRIVATE_PERIODS = {**PERIODS, '7_calendar': (6, 0), '365': (0, 12)}
KEY = ('account_id', 'instrument_id', 'currency')


def period_start(end, days, months):
    if not months:
        return end - timedelta(days=days)
    year, month = divmod(end.year * 12 + end.month - 1 - months, 12)
    return date(year, month + 1, min(end.day, monthrange(year, month + 1)[1]))


def dashboard_periods(projection, end, *, private_dates=False):
    """Bucket remaining (not originally purchased) quantities, without exposing all lots.

    Prior lots use the period-start market mark. Later lots use their remaining
    native acquisition cost. Transfers preserve the original holding's age.
    """
    end = date.fromisoformat(end)
    windows = PRIVATE_PERIODS if private_dates else PERIODS
    starts = {period: period_start(end, *window).isoformat() for period, window in windows.items()}
    return _windows(projection.get('replay', {}).get('lots', ()), projection.get('events', ()), starts, end.isoformat())


def custom_window(projection, start, end):
    # The dashboard and the journal have independent date controls. Never use
    # the journal page, or today's inventory when a later sale has closed it.
    events = projection['events']
    lots = position_lots_on(events, projection.get('rates', {}), end)
    result = _windows(lots, events, {'custom': start}, end)
    window = result['windows']['custom']
    window.update(end=end, split_dates=result['split_dates'])
    return window


def _windows(lots, events, starts, end):
    splits = {}
    for event in events:
        if event['kind'] in {'split', 'reverse_split'} and event['trade_date'] <= end:
            asset = str(event['instrument_id'])
            splits[asset] = max(splits.get(asset, ''), event['trade_date'])
    periods = {period: {'start': start, 'positions': {}} for period, start in starts.items()}
    with localcontext() as context:
        context.prec = PRECISION
        for period, start in starts.items():
            buckets: defaultdict[str, list[Decimal | None]] = defaultdict(lambda: [Decimal(0), Decimal(0)])
            totals: defaultdict[str, Decimal] = defaultdict(Decimal)
            for lot in lots:
                key = '|'.join(str(lot[field]) for field in KEY)
                if period == 'custom':
                    totals[key] += Decimal(lot['quantity'])
                bucket = buckets[key]
                if lot['acquired_date'] <= start:
                    bucket[0] = (bucket[0] or Decimal(0)) + Decimal(lot['quantity'])
                    continue
                cost = lot['cost_currency']
                foreign_fee = any(code != lot['currency'] and Decimal(amount)
                                  for code, amount in lot['fee_costs'].items())
                if cost is None or foreign_fee or lot['acquired_date'] > end:
                    bucket[1] = None
                elif bucket[1] is not None:
                    bucket[1] += Decimal(cost)
            periods[period]['positions'] = {
                key: {'opening_quantity': format(quantity, 'f'),
                      'new_cost': format(cost, 'f') if cost is not None else None,
                      **({'quantity': format(totals[key], 'f')} if period == 'custom' else {})}
                for key, (quantity, cost) in buckets.items()
            }
    return {'windows': periods, 'split_dates': splits}
