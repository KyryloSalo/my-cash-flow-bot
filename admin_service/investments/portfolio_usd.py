"""Read-only display conversion; never modifies ledger or native valuations."""
from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal, localcontext
from .money import PRECISION
from .portfolio_cash import assessed_cash
from .usdt_quote import CLOCK_SKEW, FRESH_FOR, KEEP_FOR, coinbase_usdt_quote


def _usdt_rate():
    from miniapp.models import YahooQuoteCache
    from miniapp.yahoo_quotes import get_cached_quote

    now = datetime.now(timezone.utc)
    primary = None
    try:
        quote = get_cached_quote('USDT-USD', cache_model=YahooQuoteCache, now=now)
        if (quote.currency == 'USD' and quote.price.is_finite() and quote.price > 0
                and quote.as_of.utcoffset() is not None and now - KEEP_FOR <= quote.as_of <= now + CLOCK_SKEW):
            primary = {'rate': format(quote.price, 'f'), 'source': 'Yahoo USDT-USD',
                       'as_of': quote.as_of.isoformat(), 'stale': quote.stale or now - quote.as_of > FRESH_FOR}
            if not primary['stale']:
                return primary
    except (OSError, ValueError):
        pass
    fallback = coinbase_usdt_quote(now=now)
    if fallback is not None and (primary is None or not fallback['stale'] or
                                 datetime.fromisoformat(fallback['as_of']) >= datetime.fromisoformat(primary['as_of'])):
        return fallback
    return primary


def display_rates(currencies):
    from miniapp.fx import get_latest_rates
    rates = {'USD': {'rate': '1', 'source': 'USD', 'as_of': None, 'stale': False}}
    fiat = set(currencies) - {'USD', 'USDT'}
    if fiat:
        try:
            snapshot = get_latest_rates('USD')
            day = datetime.strptime(snapshot.date, '%d.%m.%Y').date()
            stale = day < datetime.now(timezone.utc).date()
            for currency in fiat:
                rate = snapshot.rates.get(currency)
                if rate is not None and rate.is_finite() and rate > 0:
                    rates[currency] = {'rate': format(rate, 'f'), 'source': 'NBU', 'as_of': day.isoformat(), 'stale': stale}
        except (OSError, ValueError, ArithmeticError):
            pass
    if 'USDT' in currencies:
        # The project's NBU adapter has a USD proxy for USDT. Deliberately do
        # not use that proxy: obtain the actual traded USDT/USD quote instead.
        rate = _usdt_rate()
        if rate is not None:
            rates['USDT'] = rate
    return rates


def convert_valuations(rows, rates):
    values = deepcopy(rows)
    total = Decimal('0')
    with localcontext() as context:
        context.prec = PRECISION
        for row in values:
            fx = rates.get(row['currency'])
            native = row.get('market_value')
            row['display_fx'] = fx
            row['market_value_usd'] = None
            row['usd_exclusion'] = 'missing_price' if native is None else 'missing_fx' if fx is None else None
            if row['usd_exclusion'] is not None:
                continue
            value = Decimal(str(native)) * Decimal(fx['rate'])
            if not value.is_finite() or value < 0:
                row['usd_exclusion'] = 'invalid_value'
                continue
            row['market_value_usd'] = format(value, 'f')
            total += value
    return {'valuations': values, 'total_usd': format(total, '.2f'), 'display_currency': 'USD', 'display_rates': rates}


def usd_overlay(projection):
    # Replay already applies purchases, fees, FX and transfers to free cash.
    # Never infer cash from positions or subtract a matching USDT holding again.
    cash = assessed_cash(projection.get('replay', projection), projection.get('accounts', []))
    currencies = {row['currency'] for row in projection.get('valuations', [])}
    currencies.update(currency for balances in cash.values() for currency in balances)
    rates = display_rates(currencies)
    overlay = convert_valuations(projection.get('valuations', []), rates)
    cash_values, unknown = [], []
    with localcontext() as context:
        context.prec = PRECISION
        cash_total = Decimal('0')
        for account in projection.get('accounts', []):
            identifier = account['id']
            complete = account.get('cash_mode') == 'complete'
            if not complete:
                unknown.append(identifier)
            untracked = identifier not in cash and not complete
            for currency, native in cash.get(identifier, projection.get('cash', {}).get(identifier, {})).items():
                value = Decimal(str(native))
                fx = rates.get(currency)
                reason = 'unknown_cash' if untracked else 'invalid_value' if value < 0 or not value.is_finite() else 'missing_fx' if value and fx is None else None
                usd = None if reason else value * Decimal(fx['rate']) if fx else Decimal('0')
                cash_values.append({'account_id': identifier, 'currency': currency, 'market_value': str(native), 'market_value_usd': None if usd is None else format(usd, 'f'), 'display_fx': fx, 'usd_exclusion': reason, 'cash_basis': 'complete_balance' if complete else 'tracked_receipts_lower_bound'})
                if usd is not None:
                    cash_total += usd
        assets_total = sum((Decimal(row['market_value_usd']) for row in overlay['valuations'] if row['market_value_usd'] is not None), Decimal('0'))
        overlay.update(assets_total_usd=format(assets_total, '.2f'), cash_total_usd=format(cash_total, '.2f'), total_usd=format(assets_total + cash_total, '.2f'), cash_valuations=cash_values, cash_unknown_accounts=unknown, portfolio_partial=bool(unknown or any(row['usd_exclusion'] for row in overlay['valuations'] + cash_values)))
    return {**projection, **overlay}
