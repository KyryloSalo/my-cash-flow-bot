"""Native daily PRICE histories for instruments already authorized in a projection.

Uses the same cached provider closes as portfolio history; never scales by held
quantity, substitutes acquisition cost, or converts USDT to USD at parity.
"""
from concurrent.futures import ThreadPoolExecutor
from collections.abc import Mapping
from contextvars import copy_context
from datetime import date
from decimal import Decimal, InvalidOperation
import httpx
from .portfolio_history import provider_history, provider_listings


def asset_price_histories(projection, *, history_loader=provider_history):
    allowed = {(str(row['instrument_id']), row['currency'])
               for row in projection.get('positions', []) + projection.get('events', [])
               if row.get('instrument_id') and row.get('currency')}
    requests = []
    for instrument in projection.get('instruments', []):
        for listing in provider_listings(instrument):
            identifier, currency = str(instrument['id']), listing.get('currency')
            provider = str(listing.get('exchange', '')).lower()
            if (identifier, currency) in allowed and provider in {'yahoo', 'binance'} and listing.get('ticker'):
                key = identifier + '|' + currency
                if not any(item[0] == key for item in requests):
                    requests.append((key, provider, listing['ticker'], currency))

    def load(request):
        key, provider, ticker, currency = request
        points, reason = [], None
        try:
            verified_currency = currency
            if provider == 'binance':
                from .binance import verified_quote_currency
                verified_currency = verified_quote_currency(ticker)
                if verified_currency != currency:
                    raise ValueError('quote_currency_mismatch')
            values = history_loader(provider, ticker)
            if not isinstance(values, Mapping) or any(
                    not isinstance(day, str) or not isinstance(quote, Mapping)
                    for day, quote in values.items()):
                raise ValueError('invalid_provider_history_shape')
            for day, quote in sorted(values.items()):
                date.fromisoformat(day)
                price = Decimal(str(quote.get('price')))
                units = quote.get('currency')
                if not price.is_finite() or price <= 0 or (units != verified_currency and not (provider == 'binance' and units is None)):
                    continue
                points.append({'date': day, 'price': format(price, 'f'),
                               'as_of': quote.get('as_of'), 'source': quote.get('source')})
        except (ValueError, InvalidOperation, OSError, httpx.HTTPError, KeyError, TypeError, IndexError):
            points, reason = [], 'unverified_or_unavailable_provider_history'
        # No exchange calendar is claimed: Yahoo tolerates up to four calendar
        # days (ordinary weekends/short closures), longer gaps are explicit.
        # Binance trades daily, so a single omitted daily close breaks the path.
        max_gap_days = 1 if provider == 'binance' else 4
        gaps = [{'after': a['date'], 'before': b['date'], 'reason': 'missing_provider_closes'}
                for a, b in zip(points, points[1:])
                if (date.fromisoformat(b['date']) - date.fromisoformat(a['date'])).days > max_gap_days]
        return key, {'ticker': ticker, 'currency': currency, 'provider': provider, 'points': points,
                     'status': 'available' if points else 'unavailable', 'reason': reason,
                     'max_gap_days': max_gap_days, 'gaps': gaps,
                     'gap_policy': 'daily' if provider == 'binance' else 'conservative_4_calendar_days_no_exchange_calendar',
                     'kind': 'unit_price', 'interpolated': False}

    with ThreadPoolExecutor(max_workers=6) as pool:
        return dict(pool.map(lambda context, request: context.run(load, request),
                             [copy_context() for _ in requests], requests))
