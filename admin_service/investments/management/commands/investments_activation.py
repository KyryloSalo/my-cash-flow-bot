"""Protected production operation for the two independently pinned Telegram accounts."""
import hashlib
import json
import re
from decimal import localcontext
from pathlib import Path

from django.conf import settings
from django.core.management.base import BaseCommand, CommandError
from django.db import IntegrityError, connection, transaction
from django.utils.crypto import constant_time_compare

from investments.canary_identity import account_seal, activation_binding, ordinary_sessions
from investments.models import InvestmentCanaryActivation, InvestmentScope
from investments.money import DomainError
from users.models import TelegramUser, UserAdminState, UserAuthIdentity
from .provision_investments_demo import (
    MAX_BUNDLE_BYTES, _provision, _require, _select, _validated_bundle,
)


HANDLES = ('bimkas2', 'salesssales')
SEED_PATH = Path(__file__).resolve().parents[2] / 'seeds' / 'cohort.json'


def _verified_accounts(cohort, *, locked):
    accounts = {}
    for uid, handle in sorted(cohort):
        user = _select(TelegramUser.objects.filter(pk=uid), locked).first()
        policy = _select(UserAdminState.objects.filter(telegram_user_id=uid), locked).first()
        _require(user and policy and not policy.is_blocked and policy.status not in (
            UserAdminState.Status.BANNED, UserAdminState.Status.INACTIVE,
        ), 'demo_identity_not_confirmed')
        # The independently pinned ID selects the account. The saved handle only
        # corroborates the pin, including for ordinary bot/browser sign-in.
        matches = list(UserAuthIdentity.objects.filter(
            provider__in=(UserAuthIdentity.Provider.TELEGRAM_OIDC, UserAuthIdentity.Provider.TELEGRAM_MINIAPP),
            profile__preferred_username__iexact=handle,
        ).exclude(subject='').values_list('telegram_user_id', 'profile__id'))
        _require(all(owner == uid and type(claim) is int and claim == uid for owner, claim in matches)
                 and (matches or (user.username or '').casefold() == handle),
                 'demo_identity_not_confirmed')
        session = ordinary_sessions().filter(telegram_user_id=uid).order_by('pk')
        if locked:
            session = session.select_for_update(of=('self',))
        _require(session.values_list('pk', flat=True).first() is not None, 'demo_identity_not_confirmed')
        accounts[uid] = user
    return accounts


def _account_timestamps(cohort, *, locked):
    return {uid: user.created_at.isoformat() for uid, user in _verified_accounts(cohort, locked=locked).items()}


def _seed(ids, digest):
    _require(re.fullmatch(r'[0-9a-f]{64}', digest), 'invalid_demo_digest')
    with SEED_PATH.open('rb') as source:
        raw = source.read(MAX_BUNDLE_BYTES + 1)
    _require(len(raw) <= MAX_BUNDLE_BYTES and hashlib.sha256(raw).hexdigest() == digest, 'invalid_demo_digest')
    data = json.loads(raw)
    handles = HANDLES if len(ids) == 2 else HANDLES[1:]
    slots = [1, 2] if len(ids) == 2 else [2]
    _require('cohort' not in data and [p['tester'] for p in data['plans']] == slots)
    data['cohort'] = [{'telegram_id': uid, 'handle': handle} for uid, handle in zip(ids, handles, strict=True)]
    return _validated_bundle(data, digest, approved_ids=ids)


class Command(BaseCommand):
    help = 'Preflight, activate or disable the protected Investments demo cohort.'

    def add_arguments(self, parser):
        parser.add_argument('--action', choices=('status', 'activate', 'disable'), required=True)
        parser.add_argument('--telegram-id', default='')
        parser.add_argument('--seed-sha256', default='')
        parser.add_argument('--binding', default='')

    def handle(self, *args, **options):
        try:
            with localcontext() as ctx, transaction.atomic():
                ctx.prec = 64
                result = self._operate(**{key: options[key] for key in ('action', 'telegram_id', 'seed_sha256', 'binding')})
        except (OSError, KeyError, TypeError, ValueError, ArithmeticError, DomainError, IntegrityError):
            raise CommandError('investments_activation_refused') from None
        self.stdout.write(json.dumps(result))

    def _operate(self, *, action, telegram_id, seed_sha256, binding):
        if action != 'status':
            _require(connection.vendor == 'postgresql', 'operator_requires_postgresql')
            with connection.cursor() as cursor:
                cursor.execute('SELECT pg_try_advisory_xact_lock(%s, %s)', [867061, 12])
                _require(cursor.fetchone()[0], 'investments_operator_busy')
        grants = InvestmentCanaryActivation.objects.all()
        if action == 'disable':
            _require(not binding, 'unexpected_activation_binding')
            grants.delete()
            _require(not grants.exists(), 'disable_readback_failed')
            return {'status': 'disabled', 'enabled': False}
        if action == 'status' and not (telegram_id or seed_sha256 or binding):
            return {'status': 'grant_present'} if grants.exists() else {'status': 'disabled', 'enabled': False}

        _require(settings.INVESTMENTS_CANARY_ENABLED is False, 'configured_canary_conflict')
        _require(not settings.INVESTMENTS_CANARY_ACTIVATION_DISABLED, 'operator_kill_switch_on')
        fields = telegram_id.split(',')
        _require(len(fields) in (1, 2) and all(re.fullmatch(r'[1-9][0-9]{0,18}', part) for part in fields),
                 'missing_verified_telegram_id')
        ids = tuple(map(int, fields))
        _require(len(set(ids)) == len(ids) and all(uid < 2**63 for uid in ids), 'invalid_verified_telegram_id')
        cohort, packages, marks = _seed(ids, seed_sha256)
        try:
            accounts = _verified_accounts(cohort, locked=action == 'activate')
        except CommandError as error:
            if action != 'status' or str(error) != 'demo_identity_not_confirmed':
                raise
            return {'status': 'identity_not_verified', 'identity_verified': False,
                    'enabled': None if grants.exists() else False}
        existing = list(grants.select_related('scope').order_by('pk'))
        if existing:
            _require(len(existing) == len(ids) and all(
                grant.scope.owner_user_id == uid and grant.scope.is_demo and grant.scope.family_id is None
                and grant.seed_sha256 == seed_sha256 for uid, grant in zip(ids, existing)), 'operator_grant_conflict')
        enabled = bool(existing and all(
            grant.identity_id is None and constant_time_compare(grant.identity_seal, account_seal(accounts[uid]))
            for uid, grant in zip(ids, existing, strict=True)))
        _require(not existing or enabled, 'operator_grant_conflict')
        proof = activation_binding([accounts[uid] for uid in ids], seed_sha256)
        if action == 'status':
            _require(not binding, 'unexpected_activation_binding')
            if not existing:
                _provision(cohort, packages, marks, seed_sha256, apply=False, verify_actors=_account_timestamps)
            return {'status': 'active' if enabled else 'ready', 'identity_verified': True,
                    'enabled': enabled, 'binding': proof, 'seed_sha256': seed_sha256, 'testers': len(ids)}

        _require(re.fullmatch(r'[0-9a-f]{64}', binding) and constant_time_compare(proof, binding),
                 'activation_binding_mismatch')
        if enabled:
            return {'status': 'already_active', 'enabled': True}
        _provision(cohort, packages, marks, seed_sha256, apply=True, verify_actors=_account_timestamps)
        for slot, uid in enumerate(ids, start=1):
            scope = InvestmentScope.objects.get(owner_user_id=uid, is_demo=True, family_id__isnull=True)
            seal = account_seal(accounts[uid])
            InvestmentCanaryActivation.objects.create(pk=slot, scope=scope, identity=None, identity_seal=seal,
                                                       seed_sha256=seed_sha256)
            _require(grants.filter(pk=slot, scope=scope, identity__isnull=True, identity_seal=seal,
                                   seed_sha256=seed_sha256).exists(), 'activation_readback_failed')
        return {'status': 'activated', 'enabled': True, 'testers': len(ids), 'trades_per_tester': 400}
