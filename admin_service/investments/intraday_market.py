"""Bounded completed 5m bars. Yahoo chart is unofficial and fails closed.

Binance prices retain their verified native unit; USDT is never called USD.
Yahoo bar timestamps denote opens: only completed open+5m closes are emitted.
"""
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import re

import httpx
from redis.exceptions import RedisError

from .market_history_cache import cached_series


def _yahoo_intraday(symbol, *, now: datetime | None = None, client=None):
    from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
    from miniapp.yahoo_quotes import validate_symbol
    symbol = validate_symbol(symbol)
    observed_at = now or datetime.now(timezone.utc)
    if observed_at.tzinfo is None:
        raise ValueError('intraday_requires_aware_time')
    cutoff = observed_at.astimezone(timezone.utc)
    start = cutoff - timedelta(hours=24)

    def load():
        owned = client is None
        transport = client or httpx.Client(timeout=httpx.Timeout(4, connect=1),
                                           headers={'User-Agent': 'MyCashFlowBot/1.0'})
        try:
            # Five days include the last real equity close across a weekend.
            response = transport.get('https://query1.finance.yahoo.com/v8/finance/chart/' + symbol,
                                     params={'range': '5d', 'interval': '5m', 'includePrePost': 'false'})
            response.raise_for_status()
            if len(response.content) > 2 * 1024 * 1024:
                raise ValueError('oversized_intraday_payload')
            chart = response.json()['chart']
            if chart.get('error') or len(chart['result']) != 1:
                raise ValueError('invalid_intraday_chart')
            chart = chart['result'][0]
            meta = chart['meta']
            if meta['currency'] != 'USD' or meta['dataGranularity'] != '5m':
                raise ValueError('invalid_intraday_currency_or_interval')
            stamps = chart['timestamp']
            closes = chart['indicators']['quote'][0]['close']
            if not isinstance(stamps, list) or len(stamps) != len(closes) or len(stamps) > 1500:
                raise ValueError('invalid_intraday_size')
            # Closure is evidenced by provider regular-session metadata AND an
            # actual completed final bar. Never infer holiday opens or fill an
            # in-session missing close. Local-time conversion preserves DST.
            sessions = []
            zone = None
            if meta.get('instrumentType') in {'EQUITY', 'ETF'} and meta.get('exchangeTimezoneName') == 'America/New_York':
                zone = ZoneInfo('America/New_York')
                pending = [chart.get('tradingPeriods', []),
                           meta.get('currentTradingPeriod', {}).get('regular', {})]
                while pending:
                    item = pending.pop()
                    if isinstance(item, list):
                        if len(item) > 32:
                            raise ValueError('oversized_session_metadata')
                        pending.extend(item)
                    elif isinstance(item, dict) and 'regular' in item:
                        pending.append(item['regular'])
                    elif isinstance(item, dict) and 'start' in item and 'end' in item:
                        opened = datetime.fromtimestamp(item['start'], timezone.utc)
                        ended = datetime.fromtimestamp(item['end'], timezone.utc)
                        left, right = opened.astimezone(zone), ended.astimezone(zone)
                        if (left.date() == right.date() and left.weekday() < 5 and
                                (left.hour, left.minute) == (9, 30) and
                                (right.hour, right.minute) in {(13, 0), (16, 0)}):
                            sessions.append((opened, ended))
                    if len(sessions) > 16 or len(pending) > 64:
                        raise ValueError('oversized_session_metadata')
            points = []
            previous = None
            for stamp, raw in zip(stamps, closes):
                if type(stamp) is not int or (previous is not None and stamp <= previous):
                    raise ValueError('invalid_intraday_timestamp')
                previous = stamp
                # A final live snapshot can have a non-grid timestamp; it is
                # not a completed bar and must never become a chart endpoint.
                if stamp + 300 >= cutoff.timestamp():
                    continue
                if stamp % 300:
                    raise ValueError('invalid_intraday_timestamp')
                # Yahoo can append a snapshot at each regular-session end,
                # including previous sessions. It is NOT a 16:05 close.
                if zone:
                    local = datetime.fromtimestamp(stamp, timezone.utc).astimezone(zone)
                    clock = (local.hour, local.minute)
                    if (local.weekday() >= 5 or clock < (9, 30) or clock >= (16, 0) or
                            any(stamp == end.timestamp() for _, end in sessions)):
                        continue
                instant = datetime.fromtimestamp(stamp, timezone.utc) + timedelta(minutes=5)
                if instant >= cutoff or raw is None:
                    continue
                if len(str(raw)) > 64:
                    raise ValueError('oversized_intraday_price')
                price = Decimal(str(raw))
                if (not price.is_finite() or price <= 0 or abs(price.adjusted()) > 24 or
                        len(price.as_tuple().digits) > 40 or cutoff - instant > timedelta(days=6)):
                    raise ValueError('invalid_intraday_price_or_age')
                points.append({'time': instant.isoformat(), 'as_of': instant.isoformat(),
                               'price': format(price, 'f'), 'source': 'yahoo_5m_close'})
            closed_intervals = []
            actual = {p['time'] for p in points}
            # Yahoo can advance currentTradingPeriod to tomorrow. A completed
            # 16:00 NY regular-only bar plus a verified 09:30-16:00 provider
            # schedule still proves closure until the next possible regular
            # open. A 13:00 early close needs its own dated metadata.
            ends = {end for _, end in sessions}
            if zone and any(end.astimezone(zone).hour == 16 for _, end in sessions):
                for point in points:
                    end = datetime.fromisoformat(point['time'])
                    local = end.astimezone(zone)
                    if local.weekday() < 5 and (local.hour, local.minute) == (16, 0):
                        ends.add(end)
            for end in sorted(ends):
                if end.isoformat() not in actual:
                    continue
                # The exchange cannot reopen before the next weekday's regular
                # open. Stop there even on a holiday (unknown), never extend it.
                next_day = end.astimezone(zone) + timedelta(days=1)
                while next_day.weekday() >= 5:
                    next_day += timedelta(days=1)
                reopened = next_day.replace(hour=9, minute=30, second=0, microsecond=0).astimezone(timezone.utc)
                closed_intervals.append({'start': end.isoformat(), 'end': reopened.isoformat(),
                                         'quote_as_of': end.isoformat()})
            closed = bool(zone and cutoff.astimezone(zone).weekday() in (5, 6) and
                          any(datetime.fromisoformat(c['start']) <= start and
                              cutoff < datetime.fromisoformat(c['end']) for c in closed_intervals))
            # A portfolio needs one carry-in; the asset chart needs the complete
            # last trading day, even on Sunday. Never turn either into new bars.
            session_points = []
            session_zone = meta.get('exchangeTimezoneName') if meta.get('symbol') == symbol else None
            if points and session_zone and meta.get('instrumentType') in {'EQUITY', 'ETF'}:
                exchange_zone = ZoneInfo(session_zone)
                def session_day(point):
                    return datetime.fromisoformat(point['time']).astimezone(exchange_zone).date()
                latest = session_day(points[-1])
                session_points = [p for p in points if session_day(p) == latest]
            before = [p for p in points if datetime.fromisoformat(p['time']) < start]
            inside = [p for p in points if datetime.fromisoformat(p['time']) >= start]
            points = before[-1:] + inside
            if len(points) > 300:
                raise ValueError('oversized_intraday_series')
            retained = {p['time'] for p in points}
            return {'currency': 'USD', 'points': points, 'closed_weekend': closed,
                    'zone': session_zone, 'session_points': session_points,
                    'closed_intervals': [c for c in closed_intervals if c['quote_as_of'] in retained]}
        except (InvalidOperation, KeyError, IndexError, TypeError, AttributeError, OverflowError, OSError, ZoneInfoNotFoundError) as error:
            raise ValueError('invalid_intraday_payload') from error
        finally:
            if owned:
                transport.close()
    try:
        shared = cached_series('yahoo', '5m-usd-v3-sessions:' + symbol, load, fresh_for=300)
    except RedisError as error:
        raise ValueError('shared_intraday_cache_unavailable') from error
    data = shared['data']
    if data.get('currency') != 'USD' or not isinstance(data.get('points'), list) or len(data['points']) > 300:
        raise ValueError('invalid_cached_intraday_series')
    # Cached window boundaries are re-evaluated, never actor/account cached.
    points = [p for p in data['points'] if datetime.fromisoformat(p['time']) < cutoff]
    before = [p for p in points if datetime.fromisoformat(p['time']) < start]
    points = before[-1:] + [p for p in points if datetime.fromisoformat(p['time']) >= start]
    retained = {p['time'] for p in points}
    closures = [c for c in data.get('closed_intervals', []) if c['quote_as_of'] in retained]
    weekend = (cutoff.astimezone(ZoneInfo('America/New_York')).weekday() in (5, 6) and
               any(datetime.fromisoformat(c['start']) <= start and cutoff < datetime.fromisoformat(c['end'])
                   for c in closures))
    return {'provider': 'yahoo', 'symbol': symbol, **data, 'points': points,
            'closed_weekend': weekend, 'closed_intervals': closures,
            'start': start.isoformat(), 'end': cutoff.isoformat(), 'stale': shared['stale'],
            'status': 'available' if points else 'unavailable',
            'reason': None if points else 'no_completed_intraday_bars', 'interpolated': False}


def provider_intraday(provider, symbol, *, now=None, client=None):
    """Rolling 24h of completed closes, retaining native quote currency/as_of."""
    if provider == 'yahoo':
        return _yahoo_intraday(symbol, now=now, client=client)
    if provider != 'binance':
        raise ValueError('intraday_provider_not_supported')
    if not isinstance(symbol, str) or not re.fullmatch(r'[A-Z0-9]{5,25}', symbol):
        raise ValueError('invalid_binance_symbol')
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        raise ValueError('intraday_requires_aware_time')
    start = now - timedelta(hours=24)

    def load():
        from .binance import BASE_URL, verified_quote_currency
        currency = verified_quote_currency(symbol)
        owned = client is None
        transport = client or httpx.Client(timeout=httpx.Timeout(4, connect=1))
        try:
            response = transport.get(BASE_URL + '/klines', params={
                'symbol': symbol, 'interval': '5m', 'limit': 300,
                'startTime': int(start.timestamp() * 1000), 'endTime': int(now.timestamp() * 1000),
            })
            response.raise_for_status()
            rows = response.json()
            if not isinstance(rows, list) or len(rows) > 300:
                raise ValueError('invalid_intraday_bars')
            points = []
            for row in rows:
                if not isinstance(row, list) or len(row) < 7:
                    raise ValueError('invalid_intraday_bar')
                opened, closed = int(row[0]), int(row[6])
                # Verify the declared interval; do not infer a missing close-time.
                if closed - opened != 299999:
                    raise ValueError('invalid_intraday_interval')
                stamp = datetime.fromtimestamp(closed / 1000, timezone.utc)
                price = Decimal(str(row[4]))
                if not price.is_finite() or price <= 0:
                    raise ValueError('invalid_intraday_price')
                if start <= stamp < now:
                    points.append({'time': stamp.isoformat(), 'as_of': stamp.isoformat(),
                                   'price': format(price, 'f'), 'source': 'binance_5m_close'})
            if len({point['time'] for point in points}) != len(points):
                raise ValueError('duplicate_intraday_bars')
            return {'currency': currency, 'points': sorted(points, key=lambda point: point['time'])}
        except (InvalidOperation, KeyError, IndexError, TypeError) as error:
            raise ValueError('invalid_intraday_payload') from error
        finally:
            if owned:
                transport.close()
    try:
        shared = cached_series(provider, '5m:' + symbol, load, fresh_for=60)
    except RedisError as error:
        raise ValueError('shared_intraday_cache_unavailable') from error
    data = shared['data']
    points = [point for point in data['points'] if start <= datetime.fromisoformat(point['time']) < now]
    return {'provider': provider, 'symbol': symbol, 'currency': data['currency'], 'points': points,
            'start': start.isoformat(), 'end': now.isoformat(), 'stale': shared['stale'],
            'status': 'available' if points else 'unavailable',
            'reason': None if points else 'no_completed_intraday_bars', 'interpolated': False}
