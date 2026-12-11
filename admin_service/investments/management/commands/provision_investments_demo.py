"""Import the explicit one- or two-actor demo bundle with the flag off."""
import hashlib
import json
import re
from collections import Counter
from datetime import date, datetime, timedelta
from decimal import Decimal, localcontext
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

from django.conf import settings
from django.core.management import BaseCommand, CommandError
from django.db import IntegrityError, transaction
from django.utils import timezone

from investments import services
from investments.demo import demo_context
from investments.importing import import_identity, import_payload
from investments.models import InvestmentScope
from investments.money import DomainError
from miniapp.investments_canary_access import configured_canary_ids
from users.models import TelegramUser, UserAdminState, UserAuthIdentity, UserAuthSession


SYMBOLS = dict(AAPL='stock', MSFT='stock', NVDA='stock', SPY='etf', QQQ='etf', GLD='etf',
               BND='etf', VXUS='etf', **{'BTC-USD': 'crypto', 'ETH-USD': 'crypto'})
MAX_BUNDLE_BYTES = 3 * 1024 * 1024
OIDC = UserAuthIdentity.Provider.TELEGRAM_OIDC


def _require(condition, code='invalid_demo_bundle'):
    if not condition:
        raise CommandError(code)


def _money(value):
    _require(isinstance(value, str) and re.fullmatch(r'[0-9]{1,10}(?:\.[0-9]{1,32})?', value))
    number = Decimal(value)
    _require(number > 0)
    return number


def _day(value):
    result = date.fromisoformat(value)
    _require(result.isoformat() == value)
    return result


def _close(quote, trade_day):
    _require(quote['currency'] == 'USD' and quote['source'] == 'yahoo_daily_close')
    moment = datetime.fromisoformat(quote['as_of'])
    _require(moment.utcoffset() is not None and moment.date() == trade_day)
    return _money(quote['price'])


def _validated_bundle(bundle, digest, *, approved_ids=None):
    size = len(bundle['cohort'])
    _require(bundle['version'] == 1 and size == len(bundle['plans']) and size in (1, 2))
    cohort = [(binding['telegram_id'], binding['handle']) for binding in bundle['cohort']]
    ids = tuple(uid for uid, _ in cohort)
    if approved_ids is None:
        approved_ids = configured_canary_ids()
    _require(all(type(uid) is int and 0 < uid < 2**63 for uid in ids)
             and len(set(ids)) == size and ids == approved_ids, 'demo_cohort_mismatch')
    _require(all(isinstance(handle, str) and re.fullmatch(r'[a-z0-9_]{5,32}', handle) for _, handle in cohort)
             and len({handle for _, handle in cohort}) == size)
    valuation = _day(bundle['valuation_date'])
    _require(valuation <= timezone.localdate())
    feed = bundle['observations']
    _require(set(feed) == set(SYMBOLS))
    marks = {}
    for symbol, series in feed.items():
        _require(0 < len(series) <= 732)
        latest = _day(max(series))
        _require(1 <= (valuation - latest).days <= 5)
        marks[symbol] = _close(series[latest.isoformat()], latest)
    packages = []
    signatures = []
    for index, ((uid, _), plan) in enumerate(zip(cohort, bundle['plans'], strict=True), 1):
        start = _day(plan['opening_date'])
        slot = plan['tester']
        _require(type(slot) is int and slot in ((1, 2) if size == 1 else (index,)) and plan['synthetic'] is True
                 and plan['valuation_date'] == bundle['valuation_date']
                 and 729 <= (valuation - start).days <= 732 and len(plan['events']) == 400)
        opening = _money(plan['opening_cash'])
        prefix = f'vydno/investments/demo/v1/{digest}/{uid}'
        broker = str(uuid5(NAMESPACE_URL, prefix))
        instruments = {s: str(uuid5(NAMESPACE_URL, f'{prefix}/{s}')) for s in SYMBOLS}
        events, signature = [], []
        last_day = start
        for sequence, row in enumerate(plan['events'], 1):
            symbol = row['instrument_id']
            day = _day(row['trade_date'])
            _require(last_day <= day < valuation and type(row['sequence']) is int and row['sequence'] == sequence
                     and row['kind'] in ('buy', 'sell') and row['currency'] == 'USD')
            last_day = day
            quote = feed[symbol][day.isoformat()]
            price = _close(quote, day)
            quantity = _money(row['quantity'])
            _require(price == _money(row['price']) and row['close_as_of'] == quote['as_of']
                     and row['close_source'] == quote['source'])
            signature.append((day, symbol, row['kind'], quantity, price))
            events.append(dict(id=f'canary-tester-{slot}-{sequence:04d}', account_id=broker,
                               instrument_id=instruments[symbol], kind=row['kind'], trade_date=day.isoformat(),
                               sequence=sequence, quantity=row['quantity'], price=row['price'], currency='USD',
                               raw_source={'synthetic': True, 'close_as_of': quote['as_of'], 'close_source': quote['source']}))
        _require(Counter(row['kind'] for row in events) == {'buy': 320, 'sell': 80}
                 and set(row['instrument_id'] for row in events) == set(instruments.values()))
        packages.append(dict(scope='personal', accounts=[dict(id=broker, name=f'ДЕМО · Портфель {slot}',
            broker='DEMO USD', cash_mode='complete',
            opening_cash=[dict(date=start.isoformat(), currency='USD', amount=format(opening, '.24f'), sequence=0)])],
            instruments=[dict(id=instruments[s], name=s, asset_type=kind,
                listings=[dict(ticker=s, exchange='yahoo', currency='USD')]) for s, kind in SYMBOLS.items()], events=events))
        signatures.append(signature)
    _require(size == 1 or signatures[0] != signatures[1])
    return cohort, packages, marks


def _select(query, locked):
    return query.select_for_update() if locked else query


def _verified_actors(cohort, *, locked):
    # Same lock order as confirmed erasure: users, then their private graph.
    timestamps = {}
    now = timezone.now()
    for uid, handle in sorted(cohort):
        user = _select(TelegramUser.objects.filter(pk=uid), locked).values('created_at').first()
        policy = _select(UserAdminState.objects.filter(telegram_user_id=uid), locked).values('is_blocked', 'status').first()
        identity = _select(UserAuthIdentity.objects.filter(
            telegram_user_id=uid, provider=OIDC,
        ).exclude(subject=''), locked).values('pk', 'profile__id', 'profile__preferred_username').first()
        _require(user and policy and not policy['is_blocked'] and policy['status'] not in (
            UserAdminState.Status.BANNED, UserAdminState.Status.INACTIVE,
        ) and identity and identity['profile__id'] == uid
            and str(identity['profile__preferred_username']).casefold() == handle, 'demo_identity_not_confirmed')
        session = _select(UserAuthSession.objects.filter(
            telegram_user_id=uid, identity_id=identity['pk'], auth_mode=OIDC, revoked_at__isnull=True,
            expires_at__gt=now, created_at__gte=now - timedelta(days=1),
        ), locked).values_list('pk', flat=True).first()
        _require(session is not None, 'demo_identity_not_confirmed')
        timestamps[uid] = user['created_at'].isoformat()
    return timestamps


def _valuation(projection, package, marks):
    expected = {row['id']: marks[row['name']] for row in package['instruments']}
    positions = {row['instrument_id']: Decimal(row['quantity']) for row in projection['positions']}
    _require(positions.keys() == expected.keys(), 'demo_valuation_mismatch')
    cash = Decimal(projection['cash'][package['accounts'][0]['id']]['USD'])
    assets = sum(positions[key] * mark for key, mark in expected.items())
    _require(abs(cash + assets - Decimal('120000')) <= Decimal('.01'), 'demo_valuation_mismatch')


def _readback(uid, scope, key, package, marks):
    _require(scope.revision == 1 and scope.receipts.filter(actor_user_id=uid, key=key).exists(), 'demo_scope_conflict')
    _require(not any(q.exists() for q in (scope.accounts.exclude(owner_user_id=uid, family_id=None, linked_account_id=None),
        scope.instruments.exclude(owner_user_id=uid, family_id=None), scope.profiles, scope.prices)), 'demo_scope_conflict')
    with demo_context(uid) as ready:
        _require(ready, 'demo_scope_conflict')
        state = services.state(uid)
    account = scope.accounts.first()
    _require(account and scope.accounts.count() == 1
             and str(account.pk) == package['accounts'][0]['id']
             and account.opening_cash == package['accounts'][0]['opening_cash']
             and account.cash_mode == 'complete' and account.voided_at is None and account.archived_at is None
             and [row['id'] for row in state['accounts']] == [str(account.pk)]
             and not state['ledger_accounts']
             and not state['legacy_accounts'] and scope.events.count() == len(package['events']), 'demo_scope_conflict')
    instruments = {str(row.pk): (row.name, row.asset_type, row.listings, row.voided_at)
                   for row in scope.instruments.all()}
    _require(instruments == {row['id']: (row['name'], row['asset_type'], row['listings'], None)
                             for row in package['instruments']}, 'demo_scope_conflict')
    actual = {row.external_id: (row.owner_user_id, row.family_id, row.account_id, row.kind, row.trade_date.isoformat(),
                               row.sequence, row.payload, row.deleted_at) for row in scope.events.all()}
    expected = {import_identity(row): (uid, None, account.pk, row['kind'], row['trade_date'],
                row['sequence'], {**import_payload(row), 'raw_source': row['raw_source']}, None) for row in package['events']}
    _require(actual == expected, 'demo_scope_conflict')
    _valuation(state, package, marks)


def _provision(cohort, packages, marks, digest, *, apply, verify_actors=_verified_actors):
    key = 'investments-demo-v1:' + digest
    with transaction.atomic():
        timestamps = verify_actors(cohort, locked=apply)
        actors = [uid for uid, _ in cohort]
        existing = {scope.owner_user_id: scope for scope in _select(InvestmentScope.objects.filter(
            owner_user_id__in=actors, family_id__isnull=True, is_demo=True,
        ).order_by('owner_user_id'), apply)}
        if existing:
            _require(set(existing) == set(actors), 'demo_scope_conflict')
            for uid, package in zip(actors, packages, strict=True):
                _readback(uid, existing[uid], key, package, marks)
            return 'already_seeded'
        if not apply:
            # No call to prepare here: even an ordinary preview may create a scope.
            from investments.engine import replay
            for package in packages:
                account = package['accounts'][0]
                opening = account['opening_cash'][0]
                projected = replay([dict(id='opening', kind='opening_cash', account_id=account['id'],
                    trade_date=opening['date'], sequence=0, currency='USD', amount=opening['amount']),
                    *package['events']], {}, cash_mode='complete')
                _valuation(projected, package, marks)
            return 'ready'
        for uid, package in zip(actors, packages, strict=True):
            scope = InvestmentScope.objects.create(owner_user_id=uid, is_demo=True)
            with demo_context(uid) as ready:
                _require(ready, 'demo_scope_conflict')
                draft = services.prepare(uid, {'action': 'import', 'data': {'package': package}}, compact=True)
                _require(draft['scope_id'] == str(scope.pk) and len(draft['preview']['proposed_events']) == 400,
                         'demo_scope_conflict')
                _valuation(draft['preview'], package, marks)
                services.commit(uid, draft, idempotency_key=key, expected_actor_created_at=timestamps[uid], compact=True)
            scope.refresh_from_db()
            _readback(uid, scope, key, package, marks)
    return 'seeded'


class Command(BaseCommand):
    help = 'Preflight or provision the approved demo bundle. Does not enable the canary.'

    def add_arguments(self, parser):
        parser.add_argument('--bundle', type=Path, required=True)
        parser.add_argument('--sha256', required=True)
        parser.add_argument('--apply', action='store_true')
        parser.add_argument('--confirm', default='')

    def handle(self, *args, **options):
        _require(settings.INVESTMENTS_CANARY_ENABLED is False, 'demo_gate_must_be_off')
        digest = options['sha256']
        _require(re.fullmatch(r'[0-9a-f]{64}', digest), 'invalid_demo_digest')
        _require(not options['apply'] or options['confirm'] == digest, 'demo_write_not_confirmed')
        try:
            with options['bundle'].open('rb') as source:
                raw = source.read(MAX_BUNDLE_BYTES + 1)
            _require(len(raw) <= MAX_BUNDLE_BYTES and hashlib.sha256(raw).hexdigest() == digest, 'invalid_demo_digest')
            with localcontext() as ctx:
                ctx.prec = 64
                cohort, packages, marks = _validated_bundle(json.loads(raw), digest)
                result = _provision(cohort, packages, marks, digest, apply=options['apply'])
        except (OSError, KeyError, TypeError, ValueError, ArithmeticError, DomainError, IntegrityError):
            raise CommandError('demo_provisioning_refused') from None
        self.stdout.write(json.dumps({'status': result, 'bundle_sha256': digest, 'portfolios': len(cohort), 'trades_per_portfolio': 400}))
