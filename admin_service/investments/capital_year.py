"""Read-only annual journal summary from authorized FIFO replay. Not a tax calculation."""
from collections import defaultdict
from decimal import Decimal, localcontext

from .money import PRECISION, ZERO, optional_sum, wire


def _sale(row, audit, uncertain):
    unit = row['currency']
    allocations = audit.get('allocations') or []
    fees = audit.get('fees', [])
    cost = net = profit = None
    if (allocations and not uncertain and all(
        part.get('cost_currency') is not None and not any(
            currency != unit and Decimal(value) for currency, value in part.get('fee_costs', {}).items()
        ) for part in allocations
    )):
        cost = sum((Decimal(part['cost_currency']) for part in allocations), ZERO)
    if audit.get('gross') is not None and all(fee['currency'] == unit for fee in fees):
        net = Decimal(audit['gross']) - sum((Decimal(fee['amount']) for fee in fees), ZERO)
    if (cost is not None and net is not None and audit.get('profit_currency') == unit
            and audit.get('profit_native') is not None):
        profit = Decimal(audit['profit_native'])
    return {**{key: row[key] for key in ('id', 'trade_date', 'instrument_id', 'currency')},
            'net': net, 'cost': cost, 'profit': profit}


def annual_summary(replay, rows, year, sale_page, size):
    """Aggregate every matched event; retain only the requested page of sale details."""
    start = (sale_page - 1) * size
    sales = []
    gains, dividends = defaultdict(list), defaultdict(list)
    count = 0
    uncertain = any(w.get('code') == 'unsupported_corporate_action' for w in replay.get('warnings', []))
    with localcontext() as context:
        context.prec = PRECISION
        for row in rows:
            audit = replay.get('events', {}).get(row['id'], {})
            if row['kind'] == 'sell':
                sale = _sale(row, audit, uncertain)
                gains[row['currency']].append(sale['profit'])
                if start <= count < start + size:
                    sales.append(sale)
                count += 1
            elif row['kind'] in ('dividend', 'dividend_correction'):
                amount = audit.get('gross')
                dividends[row['currency']].append(Decimal(amount) if amount is not None else None)
        return wire({'year': year, 'count': count, 'sales': sales, 'sale_page': sale_page,
                     'has_more': count > start + size,
                     'gains': {k: optional_sum(v) for k, v in gains.items()},
                     'dividends': {k: optional_sum(v) for k, v in dividends.items()}})
