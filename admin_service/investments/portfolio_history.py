"""Read-only historical valuation using dated provider closes and ledger replay.

A previous trading close is carried for at most seven calendar days, retaining
its actual timestamp. Missing price/FX and unknown broker cash remain explicit.
No acquisition price, interpolation, or current FX is used as historical data.
"""
from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import re
import httpx
from .engine import replay
from .portfolio_cash import assessed_cash


def provider_listings(instrument):
    """Legacy JSON can hold a mapping or non-object entries, not market listings."""
    listings = instrument.get('listings')
    if isinstance(listings, list):
        yield from (row for row in listings if isinstance(row, dict))


def preview_two_year_history():
    # Opt-in only: preserve the isolated one-year portfolio fixture/cache contract.
    from django.conf import settings
    from .demo import demo_selected
    return demo_selected() or (settings.configured and getattr(settings, 'INVESTMENTS_MARKET_PREVIEW', False))


def provider_history(provider, symbol):
    from django.core.cache import cache
    from miniapp.yahoo_quotes import YahooQuoteError, admit_history_refresh, validate_symbol, validate_currency
    symbol = validate_symbol(symbol)
    if provider not in {'yahoo', 'binance'}:
        raise ValueError('unsupported history provider')
    extended = preview_two_year_history()
    key = ('investments:daily-close:v2-2y:' if extended else 'investments:daily-close:v1:') + provider + ':' + symbol
    cached = cache.get(key)
    if cached is not None:
        return cached
    if provider == 'yahoo' and not admit_history_refresh(symbol):
        raise YahooQuoteError('Yahoo history refresh temporarily unavailable')
    result = {}
    with httpx.Client(timeout=12, headers={'User-Agent': 'MyCashFlowBot/1.0'}) as client:
        if provider == 'yahoo':
            response = client.get('https://query1.finance.yahoo.com/v8/finance/chart/' + symbol,
                                  params={'range': '2y' if extended else '1y', 'interval': '1d'})
            response.raise_for_status()
            chart = response.json()['chart']['result'][0]
            unit = chart['meta']['currency']
            currency = validate_currency(unit)
            scale = Decimal('100') if unit in {'GBp', 'ZAc', 'ILA'} else Decimal('1')
            closes = chart['indicators']['quote'][0]['close']
            for stamp, raw in zip(chart.get('timestamp', []), closes):
                if raw is None:
                    continue
                price = Decimal(str(raw)) / scale
                instant = datetime.fromtimestamp(stamp, timezone.utc)
                # Yahoo's daily bar is timestamped at its opening, not its close.
                # Exclude the current UTC day rather than call a live bar closed.
                if instant.date() >= datetime.now(timezone.utc).date():
                    continue
                if price.is_finite() and price > 0:
                    result[instant.date().isoformat()] = {'price': str(price), 'currency': currency,
                                                          'as_of': instant.isoformat(), 'source': 'yahoo_daily_close'}
        else:
            if not re.fullmatch(r'[A-Z0-9]{5,25}', symbol):
                raise ValueError('invalid Binance symbol')
            from .binance import BASE_URL
            response = client.get(BASE_URL + '/klines', params={'symbol': symbol, 'interval': '1d', 'limit': 740 if extended else 366})
            response.raise_for_status()
            for row in response.json():
                # Never label an unfinished candle as a daily close.
                instant = datetime.fromtimestamp(int(row[6]) / 1000, timezone.utc)
                if instant >= datetime.now(timezone.utc):
                    continue
                price = Decimal(str(row[4]))
                if price.is_finite() and price > 0:
                    result[instant.date().isoformat()] = {'price': str(price), 'currency': None,
                                                          'as_of': instant.isoformat(), 'source': 'binance_daily_close'}
    cache.set(key, result, 4 * 60 * 60)
    return result


def historical_portfolio(projection, *, today=None, start=None, history_loader=provider_history):
    today = date.fromisoformat(today) if isinstance(today, str) else today or date.today()
    default_start = (today.replace(year=today.year - 2, day=28) if today.month == 2 and today.day == 29
                     else today.replace(year=today.year - 2)) if preview_two_year_history() else today - timedelta(days=365)
    start = date.fromisoformat(start) if isinstance(start, str) else start or default_start
    if start > today or (today - start).days > 732:
        raise ValueError('history window must be at most 732 days')
    instruments = {str(row['id']): row for row in projection.get('instruments', [])}
    listings = {}
    requests = set()
    currencies = {row.get('currency') for row in projection.get('events', []) if row.get('currency')}
    for event in projection.get('events', []):
        currencies.update(event[key] for key in ('to_currency', 'withheld_currency') if event.get(key))
        currencies.update(fee['currency'] for fee in event.get('fees', []) if fee.get('currency'))
    opening = []
    for account in projection.get('accounts', []):
        for index, row in enumerate(account.get('opening_cash', [])):
            currencies.add(row['currency'])
            if row.get('date') or row.get('trade_date'):
                opening.append({**row, 'id': f"history-opening:{account['id']}:{index}", 'kind': 'opening_cash',
                                'account_id': account['id'], 'trade_date': row.get('date') or row['trade_date']})
    for identifier, instrument in instruments.items():
        for listing in provider_listings(instrument):
            provider = str(listing.get('exchange', '')).lower()
            if provider in {'yahoo', 'binance'} and listing.get('ticker'):
                listings[(identifier, listing.get('currency'))] = (provider, listing['ticker'])
                currencies.add(listing.get('currency'))
                requests.add((provider, listing['ticker']))
    fx_symbols = {'EUR': 'EURUSD=X', 'GBP': 'GBPUSD=X', 'USDT': 'USDT-USD', 'UAH': 'UAH=X'}
    requests.update(('yahoo', fx_symbols[c]) for c in currencies if c in fx_symbols)
    histories, binance_units, failures = {}, {}, []
    def load(key):
        try:
            unit = None
            if key[0] == 'binance':
                from .binance import verified_quote_currency
                unit = verified_quote_currency(key[1])
            return key, history_loader(*key), unit, None
        except (ValueError, OSError, httpx.HTTPError, KeyError, TypeError, IndexError) as error:
            return key, {}, None, type(error).__name__
    with ThreadPoolExecutor(max_workers=6) as pool:
        for key, values, unit, error in pool.map(lambda context, key: context.run(load, key),
                                                [copy_context() for _ in requests], sorted(requests)):
            histories[key] = values
            if unit is not None:
                binance_units[key] = unit
            if error:
                failures.append({'provider': key[0], 'symbol': key[1], 'reason': 'history_unavailable', 'error_type': error})
    def close(key, day):
        values = histories.get(key, {})
        for age in range(8):
            found = values.get((day - timedelta(days=age)).isoformat())
            if found is not None:
                return found
        return None
    def fx(currency, day):
        if currency == 'USD':
            return Decimal('1'), {'source': 'USD', 'as_of': day.isoformat(), 'rate': '1'}
        quote = close(('yahoo', fx_symbols.get(currency)), day)
        if quote is None:
            return None, None
        price = Decimal(quote['price'])
        rate = Decimal('1') / price if currency == 'UAH' else price
        return rate, {**quote, 'rate': str(rate)}
    accounts = projection.get('accounts', [])
    modes = {row['id']: 'partial' if row.get('cash_mode') != 'complete' else 'complete' for row in accounts}
    unknown = [row['id'] for row in accounts if row.get('cash_mode') != 'complete']
    events = opening + projection.get('events', [])
    rates = projection.get('rates', {})
    # Cash settlements have their own dates, including fees paid before the
    # parent trade. Replay all events once; only positions use trade-date cuts.
    cash_ledger = replay(events, rates, cash_modes=modes)
    trade_days = {row['trade_date'] for row in events}
    last_trade_day = max(trade_days, default='')
    cash_days = {row['date'] for row in cash_ledger['cash_movements']}
    daily_positions = daily_cash = None
    points = []
    for offset in range((today - start).days + 1):
        day = start + timedelta(days=offset)
        day_key = day.isoformat()
        # Cache accounting inputs, never prices: valuations still use each day's close and FX.
        if daily_positions is None or day_key in trade_days:
            daily_positions = (cash_ledger['positions'] if day_key >= last_trade_day else
                               replay([row for row in events if row['trade_date'] <= day_key], rates,
                                      cash_modes=modes, include_audit=False)['positions'])
        if daily_cash is None or day_key in cash_days:
            daily_cash = assessed_cash(cash_ledger, accounts, as_of=day_key)
        positions, cash_values, gaps = [], [], []
        assets, cash_total = Decimal('0'), Decimal('0')
        for position in daily_positions:
            key = listings.get((str(position['instrument_id']), position['currency']))
            quote = close(key, day)
            if quote:
                unit = quote.get('currency')
                if key in binance_units:
                    verified = binance_units[key]
                    if unit is None:
                        unit = verified
                    elif unit != verified:
                        quote = None
                if unit != position['currency']:
                    quote = None
            rate, evidence = fx(position['currency'], day)
            valid = quote and rate is not None
            value = Decimal(position['quantity']) * Decimal(quote['price']) * rate if valid else None
            positions.append({**position, 'price': quote['price'] if quote else None,
                              'market_value_usd': format(value, 'f') if value is not None else None,
                              'quote_as_of': quote.get('as_of') if quote else None,
                              'source': quote.get('source', key[0] if key else None) if quote else None, 'display_fx': evidence})
            if value is None:
                gaps.append({'instrument_id': position['instrument_id'], 'reason': 'missing_price_or_fx'})
            else:
                assets += value
        for account_id, balances in daily_cash.items():
            for currency, amount in balances.items():
                rate, evidence = fx(currency, day)
                valid = rate is not None or not Decimal(amount)
                value = Decimal(amount) * rate if valid and rate is not None else Decimal('0') if valid else None
                cash_values.append({'account_id': account_id, 'currency': currency, 'market_value': amount,
                                    'market_value_usd': format(value, 'f') if value is not None else None, 'display_fx': evidence,
                                    'cash_basis': 'tracked_receipts_lower_bound' if account_id in unknown else 'complete_balance'})
                if value is not None:
                    cash_total += value
                else:
                    gaps.append({'account_id': account_id, 'currency': currency, 'reason': 'missing_cash_fx'})
        partial = bool(gaps or unknown)
        points.append({'date': day.isoformat(), 'total_usd': None if partial else format(assets + cash_total, '.2f'),
                       'assessed_total_usd': format(assets + cash_total, '.2f'), 'assets_total_usd': format(assets, '.2f'),
                       'cash_total_usd': format(cash_total, '.2f'), 'positions': positions, 'cash_valuations': cash_values,
                       'partial': partial, 'cash_unknown_accounts': unknown, 'gaps': gaps})
    return {'currency': 'USD', 'source': 'provider_daily_close', 'points': points, 'gaps': failures,
            'start': start.isoformat(), 'end': today.isoformat(), 'interpolated': False}
