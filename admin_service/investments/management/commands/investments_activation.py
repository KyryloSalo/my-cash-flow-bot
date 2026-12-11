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

from investments.canary_identity import activation_binding, identity_seal
from investments.models import InvestmentCanaryActivation, InvestmentScope
from investments.money import DomainError
from users.models import UserAuthIdentity
from .provision_investments_demo import (
    MAX_BUNDLE_BYTES, OIDC, _provision, _require, _validated_bundle, _verified_actors,
)


HANDLES = ('bimkas2', 'salesssales')
SEED_PATH = Path(__file__).resolve().parents[2] / 'seeds' / 'cohort.json'


def _identities(cohort, *, locked):
    try:
        _verified_actors(cohort, locked=locked)
    except CommandError as error:
        if str(error) == 'demo_identity_not_confirmed':
            return None
        raise
    # This narrow check refuses inconsistent OIDC data instead of picking the
    # newest owner of a handle. The handle never selects the numeric account.
    identities = []
    for uid, handle in cohort:
        matches = list(UserAuthIdentity.objects.filter(
            provider=OIDC, profile__preferred_username__iexact=handle,
        ).exclude(subject='').order_by('pk')[:2])
        if (len(matches) != 1 or matches[0].telegram_user_id != uid
                or type(matches[0].profile.get('id')) is not int):
            return None
        identities.append(matches[0])
    return identities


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
        identities = _identities(cohort, locked=action == 'activate')
        existing = list(grants.select_related('scope').order_by('pk'))
        if existing:
            _require(len(existing) == len(ids) and all(
                grant.scope.owner_user_id == uid and grant.scope.is_demo and grant.scope.family_id is None
                and grant.seed_sha256 == seed_sha256 for uid, grant in zip(ids, existing)), 'operator_grant_conflict')
        enabled = bool(existing and identities and all(
            grant.identity_id == identity.pk and constant_time_compare(grant.identity_seal, identity_seal(identity))
            for grant, identity in zip(existing, identities, strict=True)))
        if action == 'status' and identities is None:
            return {'status': 'identity_not_verified', 'identity_verified': False,
                    'enabled': None if existing else False}
        _require(identities is not None, 'demo_identity_not_confirmed')
        _require(not existing or enabled, 'operator_grant_conflict')
        proof = activation_binding(identities, seed_sha256)
        if action == 'status':
            _require(not binding, 'unexpected_activation_binding')
            if not existing:
                _provision(cohort, packages, marks, seed_sha256, apply=False)
            return {'status': 'active' if enabled else 'ready', 'identity_verified': True,
                    'enabled': enabled, 'binding': proof, 'seed_sha256': seed_sha256, 'testers': len(ids)}

        _require(re.fullmatch(r'[0-9a-f]{64}', binding) and constant_time_compare(proof, binding),
                 'activation_binding_mismatch')
        if enabled:
            return {'status': 'already_active', 'enabled': True}
        _provision(cohort, packages, marks, seed_sha256, apply=True)
        for slot, (uid, identity) in enumerate(zip(ids, identities, strict=True), start=1):
            scope = InvestmentScope.objects.get(owner_user_id=uid, is_demo=True, family_id__isnull=True)
            seal = identity_seal(identity)
            InvestmentCanaryActivation.objects.create(pk=slot, scope=scope, identity=identity, identity_seal=seal,
                                                       seed_sha256=seed_sha256)
            _require(grants.filter(pk=slot, scope=scope, identity=identity, identity_seal=seal,
                                   seed_sha256=seed_sha256).exists(), 'activation_readback_failed')
        return {'status': 'activated', 'enabled': True, 'testers': len(ids), 'trades_per_tester': 400}
