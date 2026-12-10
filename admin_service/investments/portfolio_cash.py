"""Read-only retained cash component, never a reconstructed opening balance.

For incomplete non-margin history, only recorded receipts not subsequently spent
are assessed. An unfunded debit exhausts this component; its unknown funding is
NOT inserted into the ledger, and the broker's full balance remains unknown.
This is a lower bound, not net cash (which may be negative with missing funding).
"""
from collections import defaultdict
from decimal import Decimal, localcontext
from .money import PRECISION


def assessed_cash(ledger, accounts, *, as_of=None):
    complete = {a['id'] for a in accounts if a.get('cash_mode') == 'complete'}
    movements = [m for m in ledger.get('cash_movements', []) if as_of is None or m['date'] <= as_of]
    values = {a: dict(b) for a, b in ledger.get('cash', {}).items() if a in complete} if as_of is None else {}
    if as_of is not None:
        with localcontext() as context:
            context.prec = PRECISION
            for movement in movements:
                account, currency = movement['account_id'], movement['currency']
                if account in complete:
                    balances = values.setdefault(account, {})
                    balances[currency] = str(Decimal(balances.get(currency, '0')) + Decimal(movement['amount']))
    retained = defaultdict(lambda: defaultdict(lambda: Decimal('0')))
    with localcontext() as context:
        context.prec = PRECISION
        daily = defaultdict(list)
        for movement in movements:
            if movement['account_id'] not in complete:
                daily[(movement['date'], movement['account_id'], movement['currency'])].append(movement)
        for (_, account, currency), movements in sorted(daily.items()):
            sequences = [m.get('sequence') for m in movements]
            if None not in sequences and len(set(sequences)) == len(sequences):
                amounts = [Decimal(m['amount']) for m in sorted(movements, key=lambda m: m['sequence'])]
            else:
                # No broker ordering: the smallest retained balance over every
                # possible order is receipts first, debits last (one net step).
                # UUID/input/DB order is not economic evidence. This cannot
                # resurrect receipts already consumed within this date group.
                amounts = [sum((Decimal(m['amount']) for m in movements), Decimal('0'))]
            for amount in amounts:
                retained[account][currency] = max(Decimal('0'), retained[account][currency] + amount)
    for account, balances in retained.items():
        values[account] = {c: str(v) for c, v in balances.items()}
    return values
