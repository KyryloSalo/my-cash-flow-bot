"""Read-only marker projection from an ALREADY authorized full investment state.

Call before journal paging/filtering. Never query IDs supplied by the browser.
Only chart fields leave this seam; account selection can restrict, not widen it.
"""
FIELDS = ('id', 'account_id', 'instrument_id', 'currency', 'kind', 'trade_date', 'quantity', 'price')


def chart_trades(source, *, account_id=''):
    return [{key: row[key] for key in FIELDS if key in row}
            for row in source.get('events', [])
            if row.get('kind') in {'buy', 'sell'}
            and row.get('instrument_id') and row.get('currency')
            and (not account_id or str(row.get('account_id')) == str(account_id))]
