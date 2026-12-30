"""Read-only trade-price suggestions, separate from valuation/chart caches.

Yahoo Close may be split-adjusted. Any subsequent split makes the suggestion
unavailable: never silently present adjusted units as a broker execution price.
"""
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo
import re
import httpx

from .money import DomainError, decimal_value, iso_date


PREVIOUS_CLOSE_DAYS = 7
_UNIX_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _exchange_date(stamp, zone):
    # The maximum range includes pre-1970 dates, including on Windows where
    # datetime.fromtimestamp may reject negative Unix timestamps.
    return (_UNIX_EPOCH + timedelta(seconds=stamp)).astimezone(zone).date()


class TradeCloseRateLimited(Exception):
    def __init__(self, retry_after):
        super().__init__('trade_close_rate_limited')
        self.retry_after = retry_after


def _price_precision(hint):
    if type(hint) is not int or not 0 <= hint <= 8:
        raise ValueError('unknown_price_precision')
    return hint


def provider_price(raw, hint, unit):
    _price_precision(hint)
    price = Decimal(str(raw))
    if not price.is_finite() or price <= 0 or price.adjusted() > 20:
        raise ValueError('invalid_price')
    # priceHint describes the original unit. Minor-unit listings need two
    # additional decimal places after conversion, not the same rounding scale.
    minor = unit in {'GBp', 'ZAc', 'ILA'}
    price = price / Decimal('100') if minor else price
    price = price.quantize(Decimal(1).scaleb(-hint - (2 if minor else 0)))
    return format(decimal_value(format(price, 'f'), 'price', positive=True), 'f')


def select_close(provider, symbol, currency, day, data, *, now=None, previous_allowed=False):
    now = now or datetime.now(timezone.utc)
    target = iso_date(day, 'date')
    result = dict(status='missing', date=day, price='', currency=currency, source=provider, symbol=symbol)
    if target > now.date():
        return result
    selected = day
    if selected not in data and previous_allowed:
        selected = max((d for d in data if d < day), default=day)
    quote = data.get(selected)
    if not quote or quote.get('currency') != currency or quote.get('as_traded') is not True:
        return result
    if target - date.fromisoformat(selected) > timedelta(days=PREVIOUS_CLOSE_DAYS):
        return result
    if quote.get('stale'):
        return {**result, 'status': 'retry'}
    price = decimal_value(quote['price'], 'price', positive=True)
    return {**result, 'status': 'exact' if selected == day else 'previous',
            'date': selected, 'price': format(price, 'f'), 'source': quote['source']}


def _yahoo_daily_chart(client, symbol, now):
    """Request all sessions. Some Yahoo responses coarsen max to weekly/monthly."""
    from miniapp.yahoo_quotes import admit_history_refresh

    split_times = []

    def fetch(**window):
        response = client.get('https://query1.finance.yahoo.com/v8/finance/chart/' + symbol,
                              params={**window, 'interval': '1d', 'events': 'splits'})
        response.raise_for_status()
        chart = response.json()['chart']['result'][0]
        if chart['meta'].get('symbol', '').upper() != symbol:
            raise ValueError('symbol_mismatch')
        # A later daily response can omit a split reported in the max series.
        # Never re-admit adjusted prices by discarding a known corporate action.
        splits = chart.get('events', {}).get('splits', {})
        if not isinstance(splits, dict):
            raise ValueError('invalid_splits')
        split_times.extend(int(event['date']) for event in splits.values())
        return chart

    if not admit_history_refresh(symbol):
        raise ValueError('history_budget')
    chart = fetch(range='max')
    meta = chart['meta']
    if meta.get('dataGranularity') != '1d':
        first = meta.get('firstTradeDate')
        if type(first) is not int or first >= now.timestamp():
            raise ValueError('missing_first_trade')
        if not admit_history_refresh(symbol, explicit_dates=True):
            raise ValueError('history_budget')
        # Include the opening session even when the first trade was later that day.
        chart = fetch(period1=first - 86400, period2=int(now.timestamp()))
        if chart['meta'].get('dataGranularity') != '1d':
            raise ValueError('non_daily_history')
        if any(chart['meta'].get(k) != meta.get(k) for k in ('currency', 'exchangeTimezoneName')):
            raise ValueError('listing_changed')
    return chart, split_times


def _load(provider, symbol):
    from miniapp.yahoo_quotes import validate_currency
    now = datetime.now(timezone.utc)
    with httpx.Client(timeout=12, headers={'User-Agent': 'MyCashFlowBot/1.0'}) as client:
        if provider == 'binance':
            from .binance import BASE_URL, verified_quote_currency
            currency = verified_quote_currency(symbol)
            response = client.get(BASE_URL + '/klines', params={'symbol': symbol, 'interval': '1d', 'limit': 740})
            response.raise_for_status()
            bars = response.json()
            if not isinstance(bars, list) or len(bars) > 740:
                raise ValueError('invalid_bars')
            points = {}
            for row in bars:
                opened = datetime.fromtimestamp(int(row[0]) / 1000, timezone.utc)
                closed = datetime.fromtimestamp(int(row[6]) / 1000, timezone.utc)
                if int(row[0]) % 86400000 or int(row[6]) - int(row[0]) != 86399999 or closed >= now:
                    continue
                points[opened.date().isoformat()] = dict(price=str(row[4]), currency=currency,
                    source='binance_daily_close', as_traded=True)
            return {'points': points, 'zone': 'UTC', 'session_end': None}
        chart, split_times = _yahoo_daily_chart(client, symbol, now)
        meta = chart['meta']
        zone = ZoneInfo(meta['exchangeTimezoneName'])
        unit = meta['currency']
        currency = validate_currency(unit)
        hint = _price_precision(meta.get('priceHint'))

        stamps = chart.get('timestamp', [])
        closes = chart['indicators']['quote'][0]['close']
        # Guard malformed payloads while allowing more than a century of daily bars.
        if len(stamps) != len(closes) or len(stamps) > 65_536:
            raise ValueError('invalid_bars')
        last_split = _exchange_date(max(split_times), zone) if split_times else date.min
        period = meta.get('currentTradingPeriod', {}).get('regular', {})
        end = datetime.fromtimestamp(int(period['end']), timezone.utc) if period.get('end') else None
        # Keep currency and provenance once per symbol. Repeating them for every
        # session can exceed the shared cache's 2 MiB limit for long listings.
        prices = {}
        today = now.astimezone(zone).date()
        for stamp, raw in zip(stamps, closes):
            local_day = _exchange_date(stamp, zone)
            if raw is None or local_day < last_split or local_day > today:
                continue
            if local_day == today and not (
                    end and end.astimezone(zone).date() == local_day and now >= end + timedelta(minutes=20)):
                continue
            try:
                prices[local_day.isoformat()] = provider_price(raw, hint, unit)
            except (ValueError, ArithmeticError):
                # A bad historical close must not hide good sessions elsewhere.
                continue
        weekday_sessions = (meta.get('instrumentType') in {'EQUITY', 'ETF'} and
                            meta.get('exchangeName') in {'LSE', 'NYQ', 'NMS', 'NGM', 'NCM', 'PCX', 'ASE', 'BTS', 'GER', 'FRA', 'PAR', 'AMS', 'MIL', 'EBS'})
        return {'prices': prices, 'currency': currency, 'zone': str(zone), 'session_end': end.isoformat() if end else None,
                'weekday_sessions': weekday_sessions, 'exchange': meta.get('exchangeName')}


def session_bars(data, provider, symbol, currency, *, now):
    """Use only finished, dated bars, never the carry-in from before the window."""
    if (data.get('status') != 'available' or data.get('stale') or data.get('interpolated')
            or (data.get('provider'), data.get('symbol'), data.get('currency')) != (provider, symbol, currency)):
        return []
    points = []
    window = timedelta(days=6) if provider == 'yahoo' else timedelta(hours=24)
    bars = data.get('session_points', data['points']) if provider == 'yahoo' else data['points']
    if not isinstance(bars, list) or len(bars) > 300:
        return []
    for row in bars:
        stamp = datetime.fromisoformat(row['time'])
        if not stamp.tzinfo or stamp != datetime.fromisoformat(row['as_of']):
            return []
        if not now - window <= stamp < now:
            continue
        price = decimal_value(row['price'], 'price', positive=True)
        points.append({'time': stamp.astimezone(timezone.utc).isoformat(), 'price': format(price, 'f')})
    points.sort(key=lambda row: row['time'])
    if provider == 'yahoo' and points:
        zone = ZoneInfo(data['zone'])
        session = datetime.fromisoformat(points[-1]['time']).astimezone(zone).date()
        points = [p for p in points if datetime.fromisoformat(p['time']).astimezone(zone).date() == session]
    return points


def _trade_symbol(provider, symbol, currency):
    if provider == 'binance':
        # Check the wire shape here. The guarded loader verifies the actual
        # pair, and the requested currency must match the returned native unit.
        if not isinstance(symbol, str) or not re.fullmatch(r'[A-Z0-9]{5,25}', symbol):
            raise DomainError('invalid_symbol', 'Оберіть лістинг.')
        if not isinstance(currency, str) or not re.fullmatch(r'[A-Z][A-Z0-9]{2,11}', currency):
            raise DomainError('invalid_currency', 'Оберіть валюту лістингу.')
        return symbol
    if provider != 'yahoo':
        raise DomainError('invalid_provider', 'Оберіть джерело котирувань.')
    from miniapp.yahoo_quotes import validate_currency, validate_symbol
    if validate_currency(currency) != currency:
        raise DomainError('invalid_currency', 'Оберіть валюту лістингу.')
    return validate_symbol(symbol)


def intraday_prices(provider, symbol, currency):
    from .intraday_market import provider_intraday
    points = []
    try:
        if _trade_symbol(provider, symbol, currency) == symbol:
            series = provider_intraday(provider, symbol)
            points = session_bars(series, provider, symbol, currency, now=datetime.now(timezone.utc))
    except (ValueError, KeyError, TypeError, DomainError, httpx.HTTPError):
        pass  # A daily fallback is preferable to displaying unverified native prices.
    return {'symbol': symbol, 'currency': currency, 'points': points, 'source': provider}


def _quote_window(data, target):
    """Expand only the requested session and the validated lookback from Yahoo."""
    if 'prices' not in data:
        return data['points']  # Binance retains its existing cache format.
    points = {}
    for offset in range(min(PREVIOUS_CLOSE_DAYS + 1, target.toordinal())):
        day = (target - timedelta(days=offset)).isoformat()
        price = data['prices'].get(day)
        if price is not None:
            points[day] = dict(price=price, currency=data['currency'], source='yahoo_daily_close', as_traded=True)
    return points


def historical_close(provider, symbol, currency, day):
    from .market_history_cache import cached_series
    symbol = _trade_symbol(provider, symbol, currency)
    target = iso_date(day, 'date')
    empty = dict(status='missing', date=day, price='', currency=currency, source=provider, symbol=symbol)
    try:
        prefix = 'trade-close:v3-pair:' if provider == 'binance' else 'trade-close:v4-daily-max:'
        series = cached_series(provider, prefix + symbol, lambda: _load(provider, symbol), fresh_for=900)
        if series['stale']:
            return {**empty, 'status': 'retry'}
        data = series['data']
        now = datetime.now(timezone.utc)
        zone = ZoneInfo(data['zone'])
        points = _quote_window(data, target)
        end = datetime.fromisoformat(data['session_end']) if data.get('session_end') else None
        from .trade_sessions import proven_non_session
        previous = provider == 'yahoo' and (proven_non_session(target, data) or
            (target == now.astimezone(zone).date() and end is not None and
             end.astimezone(zone).date() == target and now < end + timedelta(minutes=20)))
        if provider == 'binance' and target == now.date():
            previous = True
        if previous:
            candidate = max((d for d in points if d < day), default=None)
            if candidate:
                start = date.fromisoformat(candidate) + timedelta(days=1)
                # Every intervening day must be proven closed; a weekend or
                # holiday must not hide Friday's unexplained missing bar.
                previous = (target - start <= timedelta(days=PREVIOUS_CLOSE_DAYS) and
                    all(proven_non_session(start + timedelta(days=n), data)
                        for n in range(max(0, (target - start).days))))
        return select_close(provider, symbol, currency, day, points, now=now, previous_allowed=previous)
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code in {418, 429}:
            retry = exc.response.headers.get('Retry-After', '60')
            if not re.fullmatch(r'[0-9]{1,6}', retry):
                retry = '60'
            raise TradeCloseRateLimited(retry) from exc
        return {**empty, 'status': 'retry'}
    except Exception:
        # Provider/guard/metadata failure must never invent a price or expose
        # transport details. Validation errors above remain request errors.
        return {**empty, 'status': 'retry'}