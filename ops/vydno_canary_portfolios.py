"""Synthetic two-tester canary ledger; real completed USD closes, no production I/O.

Planner is pure and deterministic for a valuation date and saved provider observations.
Fractional shares are intentional. No dividends/fees/FX are invented. This is not an
investment strategy or real trading record. CLI uses the actual RC provider and
accounting/history engines, an isolated Redis guard and no database at all.
"""
from __future__ import annotations

import argparse
import calendar
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, ROUND_DOWN, localcontext
import hashlib
import json
from pathlib import Path
import random
import subprocess
import sys
import uuid

# Importing the RC must not write even ignored bytecode into its worktree.
sys.dont_write_bytecode = True

D = Decimal
SYMBOLS = (('AAPL', 'stock'), ('MSFT', 'stock'), ('NVDA', 'stock'),
           ('SPY', 'etf'), ('QQQ', 'etf'), ('GLD', 'etf'), ('BND', 'etf'),
           ('VXUS', 'etf'), ('BTC-USD', 'crypto'), ('ETH-USD', 'crypto'))


def years_before(day, years):
    year = day.year-years
    return day.replace(year=year, day=min(day.day, calendar.monthrange(year, day.month)[1]))


def build_portfolios(today, observations):
    """400 irregular synthetic trades each, 3x the recent-year buy count.

    Only exact observed execution-day closes are used. Scale quantities, never
    prices, to target USD 120k total including explicit synthetic opening cash.
    Opening cash covers every intermediate draw; future sale proceeds cannot fund
    earlier buys. Two independent fixed PRNG seeds produce separate ledgers.
    """
    with localcontext() as context:
        context.prec = 38
        return _build(today, observations)


def _build(today, observations):
    start, midpoint = years_before(today, 2), years_before(today, 1)
    histories = {}
    for symbol, _ in SYMBOLS:
        history = observations.get(symbol, {})
        selected = {}
        for day, quote in history.items():
            parsed = date.fromisoformat(day)
            if not start <= parsed < today:
                continue
            price = D(quote['price'])
            instant = datetime.fromisoformat(quote['as_of'])
            if (quote['currency'] != 'USD' or quote['source'] != 'yahoo_daily_close'
                    or not price.is_finite() or price <= 0 or instant.tzinfo is None
                    or instant.date() != parsed):
                raise ValueError('Unverified USD close: '+symbol+' '+day)
            selected[day] = quote
        if (not selected or (date.fromisoformat(min(selected))-start).days > 5
                or (today-date.fromisoformat(max(selected))).days > 5):
            raise ValueError('Missing complete two-year history: '+symbol)
        histories[symbol] = selected
    plans = []
    for tester in (1, 2):
        rng = random.Random(20261209+tester)
        raw = []
        holdings = {s: D(0) for s, _ in SYMBOLS}
        for symbol, kind in SYMBOLS:
            history = histories[symbol]
            old = sorted(d for d in history if d < midpoint.isoformat())
            recent = sorted(d for d in history if d >= midpoint.isoformat())
            if len(old) < 10 or len(recent) < 30:
                raise ValueError('Insufficient observations: '+symbol)
            # First operation anchors the full window; the remainder is irregular.
            days = [old[0]] + sorted(rng.sample(old[1:], 9)) + sorted(rng.sample(recent, 30))
            latest = D(history[max(history)]['price'])
            for index, day in enumerate(days):
                sell = index % 5 == 4
                quantity = (holdings[symbol]*D(str(rng.uniform(.08, .22))) if sell else
                            D(str(rng.uniform(180, 520)))/latest)
                holdings[symbol] += -quantity if sell else quantity
                quote = history[day]
                raw.append({'kind': 'sell' if sell else 'buy', 'instrument_id': symbol,
                    'trade_date': day, 'quantity': str(quantity), 'price': quote['price'],
                    'close_as_of': quote['as_of'], 'close_source': quote['source']})
        raw.sort(key=lambda e: (e['trade_date'], e['instrument_id']))
        net, peak = D(0), D(0)
        for event in raw:
            net += D(event['quantity'])*D(event['price'])*(1 if event['kind']=='buy' else -1)
            peak = max(peak, net)
        assets = sum(q*D(histories[s][max(histories[s])]['price']) for s,q in holdings.items())
        profit = assets-net
        scale = min(D('100000')/assets, D('120000')/(peak+profit+D('10000')))
        events = []
        quantities = Counter()
        net = peak = D(0)
        for sequence, raw_event in enumerate(raw, start=1):
            event = dict(raw_event)
            symbol = event['instrument_id']
            quantity = (D(event['quantity'])*scale).quantize(D('.00000001'), rounding=ROUND_DOWN)
            if quantity <= 0:
                raise ValueError('Trade quantity rounded to zero')
            signed = quantity*(1 if event['kind']=='buy' else -1)
            quantities[symbol] += signed
            net += signed*D(event['price'])
            peak = max(peak, net)
            event.update(id=f'canary-tester-{tester}-{sequence:04d}', account_id=f'canary-tester-{tester}',
                currency='USD', quantity=str(quantity), sequence=sequence,
                source='explicitly-synthetic-canary-real-provider-close')
            events.append(event)
        assets = sum(q*D(histories[s][max(histories[s])]['price']) for s,q in quantities.items())
        opening = D('120000')-assets+net
        if opening < peak:
            raise ValueError('Cannot fund all synthetic trades without borrowing')
        plans.append({'tester': tester, 'account_id': f'canary-tester-{tester}',
            'opening_date': start.isoformat(), 'opening_cash': str(opening),
            'valuation_date': today.isoformat(), 'events': events,
            'older_buys': sum(e['kind']=='buy' and e['trade_date']<midpoint.isoformat() for e in events),
            'recent_buys': sum(e['kind']=='buy' and e['trade_date']>=midpoint.isoformat() for e in events),
            'synthetic': True, 'fractional_shares': True,
            'target_total_usd': '120000', 'expected_cash_usd': str(opening-net),
            'expected_assets_usd': str(assets)})
    return plans


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-root', type=Path, required=True, help='Read-only RC source repository')
    parser.add_argument('--evidence', type=Path, required=True, help='New ignored run-owned evidence directory')
    parser.add_argument('--observations', type=Path, help='Replay saved real provider observations without network')
    args = parser.parse_args()
    root, evidence = args.source_root.resolve(), args.evidence.resolve()
    if evidence.exists():
        raise SystemExit('Evidence directory must be new; existing evidence is never overwritten')
    evidence.mkdir(parents=True)
    sys.path.insert(0, str(root/'admin_service'))
    source_sha = subprocess.check_output(['git', '-C', str(root), 'rev-parse', 'HEAD'], text=True).strip()
    from django.conf import settings
    # No project settings import, no DATABASES and no bot/payment configuration.
    settings.configure(INVESTMENTS_MARKET_PREVIEW=True,
        CACHES={'default': {'BACKEND': 'django.core.cache.backends.locmem.LocMemCache'}},
        REDIS_URL='redis://127.0.0.1:1/0', USE_TZ=True, SECRET_KEY='synthetic-local-canary-not-a-secret')
    container = None
    try:
        if args.observations:
            saved = json.loads(args.observations.read_text(encoding='utf8'))
            today = date.fromisoformat(saved['valuation_date'])
            feed = saved['observations']
            fetched_at = saved['fetched_at']
        else:
            container = 'vydno-canary-seed-'+uuid.uuid4().hex[:12]
            subprocess.run(['docker', 'run', '-d', '--rm', '--name', container,
                '-p', '127.0.0.1::6379', 'redis:7-alpine', 'redis-server',
                '--save', '', '--appendonly', 'no'], check=True, capture_output=True, text=True)
            binding = subprocess.check_output(['docker', 'port', container, '6379/tcp'], text=True).strip()
            settings.REDIS_URL = 'redis://'+binding+'/0'
            from redis import Redis
            redis = Redis.from_url(settings.REDIS_URL)
            # Bounded readiness, never touch any pre-existing Redis or demo.
            import time
            for attempt in range(30):
                try:
                    if redis.ping():
                        break
                except OSError:
                    pass
                except Exception as error:
                    if error.__class__.__module__.startswith('redis'):
                        pass
                    else:
                        raise
                time.sleep(.1)
            else:
                raise RuntimeError('Isolated Redis did not become ready')
            today = datetime.now(timezone.utc).date()
            fetched_at = datetime.now(timezone.utc).isoformat()
            from investments.portfolio_history import provider_history
            feed = {}
            for symbol, _ in SYMBOLS:
                feed[symbol] = provider_history('yahoo', symbol)
                print(f'{symbol}: {len(feed[symbol])} actual completed closes', flush=True)
        observations = {'valuation_date': today.isoformat(), 'fetched_at': fetched_at,
            'provider': 'actual RC investments.portfolio_history.provider_history(yahoo, symbol)',
            'endpoint': 'https://query1.finance.yahoo.com/v8/finance/chart/{symbol}?range=2y&interval=1d',
            'observations': feed}
        payload = json.dumps(observations, indent=2, sort_keys=True)
        (evidence/'provider-observations.json').write_text(payload, encoding='utf8')
        plans = build_portfolios(today, feed)
        (evidence/'synthetic-ledgers.json').write_text(json.dumps(plans, indent=2), encoding='utf8')
        from investments.engine import replay
        from investments.portfolio_history import historical_portfolio
        summaries = []
        for plan in plans:
            account = plan['account_id']
            opening = {'id': account+'-opening', 'kind': 'opening_cash', 'account_id': account,
                'currency': 'USD', 'trade_date': plan['opening_date'], 'amount': plan['opening_cash'], 'sequence': 0}
            ledger = [opening]+plan['events']
            before = json.dumps(ledger, sort_keys=True)
            result = replay(ledger, {}, cash_mode='complete')
            assert json.dumps(ledger, sort_keys=True) == before
            cash = D(result['cash'][account]['USD'])
            assert abs(cash-D(plan['expected_cash_usd'])) < D('.00000001')
            positions = {r['instrument_id']: r for r in result['positions']}
            assets = sum(D(p['quantity'])*D(feed[s][max(feed[s])]['price']) for s,p in positions.items())
            assert abs(cash+assets-D('120000')) < D('.01')
            projection = {'accounts': [{'id': account, 'cash_mode': 'complete', 'opening_cash': [
                {'date': plan['opening_date'], 'currency': 'USD', 'amount': plan['opening_cash'], 'sequence': 0}]}],
                'events': plan['events'], 'instruments': [{'id': s, 'asset_type': k,
                'listings': [{'ticker': s, 'exchange': 'yahoo', 'currency': 'USD'}]} for s,k in SYMBOLS]}
            history = historical_portfolio(projection, today=today,
                history_loader=lambda provider,symbol: feed[symbol])
            assert not history['gaps'], history['gaps'][:3]
            assert not history['interpolated']
            assert abs(D(history['points'][-1]['total_usd'])-D('120000')) <= D('.01')
            (evidence/f'tester-{plan["tester"]}-engine.json').write_text(json.dumps(result, indent=2), encoding='utf8')
            (evidence/f'tester-{plan["tester"]}-history.json').write_text(json.dumps(history, indent=2), encoding='utf8')
            summaries.append({'tester': plan['tester'], 'operations': len(plan['events']),
                'older_buys': plan['older_buys'], 'recent_buys': plan['recent_buys'],
                'positions': len(positions), 'cash_usd': str(cash), 'assets_usd': str(assets),
                'total_usd': str(cash+assets), 'charted_days': len(history['points']),
                'last_chart_total_usd': history['points'][-1]['total_usd'],
                'warnings': dict(Counter(w['code'] for w in result['warnings']))})
        runtime_hashes = {}
        for module in tuple(sys.modules.values()):
            filename = getattr(module, '__file__', None)
            if filename:
                path = Path(filename).resolve()
                if path.suffix == '.py' and path.is_relative_to(root/'admin_service'):
                    runtime_hashes[str(path.relative_to(root))] = hashlib.sha256(path.read_bytes()).hexdigest()
        coverage = {symbol: {'observations': len(history), 'first_date': min(history),
            'last_date': max(history), 'last_close': history[max(history)],
            'provider_endpoint': 'https://query1.finance.yahoo.com/v8/finance/chart/'+symbol+'?range=2y&interval=1d'}
            for symbol, history in feed.items()}
        receipt = {'status': 'passed', 'source_root': str(root), 'source_sha': source_sha,
            'source_identity_policy': 'HEAD is metadata only; imported runtime source bytes are hashed below',
            'runtime_source_sha256': dict(sorted(runtime_hashes.items())), 'real_provider_coverage': coverage,
            'valuation_date': today.isoformat(), 'fetched_at': fetched_at,
            'observations_sha256': hashlib.sha256(payload.encode()).hexdigest(),
            'mode': 'saved-real-observations' if args.observations else 'live-public-provider-history',
            'database_access': False, 'production_writes': False, 'synthetic_trades': True,
            'uah_rates': 'not supplied; pending UAH warnings are honest, no invented FX',
            'portfolio_valuation': 'USD cash plus holdings at latest completed dated USD close; not live intraday',
            'testers': summaries}
        (evidence/'receipt.json').write_text(json.dumps(receipt, indent=2), encoding='utf8')
        print(json.dumps(receipt, indent=2))
    finally:
        if container:
            subprocess.run(['docker', 'rm', '-f', container], capture_output=True, check=False)


if __name__ == '__main__':
    main()
