"""Copy only the approved first teaching plan into its owner's empty personal ledger."""
import json
from decimal import localcontext
from hashlib import sha256
from uuid import UUID, uuid5

from django.conf import settings
from django.core.management.base import BaseCommand, CommandError
from django.db import DatabaseError, connection, transaction
from django.utils.crypto import constant_time_compare

from investments import services
from investments.canary_identity import identity_seal
from investments.models import InvestmentCanaryActivation, InvestmentScope
from investments.money import DomainError
from miniapp.services import _lock_finance_scope, resolve_access
from users.models import TelegramUser, UserAdminState

from .investments_activation import HANDLES, SEED_PATH
from .provision_investments_demo import (
    MAX_BUNDLE_BYTES, OIDC, _require, _validated_bundle, _valuation,
)


def teaching_package(uid, grant):
    """Check the signed-off source. Allocate different IDs and never link money accounts."""
    with SEED_PATH.open('rb') as source:
        raw = source.read(MAX_BUNDLE_BYTES + 1)
    digest = sha256(raw).hexdigest()
    _require(len(raw) <= MAX_BUNDLE_BYTES and digest == grant.seed_sha256, 'source_mismatch')
    bundle = json.loads(raw)
    _require('cohort' not in bundle and bundle['plans'][0]['tester'] == 1, 'source_mismatch')
    bundle['cohort'] = [{'telegram_id': uid, 'handle': HANDLES[0]}]
    bundle['plans'] = bundle['plans'][:1]
    _, (data,), marks = _validated_bundle(bundle, digest, approved_ids=(uid,))
    # The demo ledger is editable. Verify its original provisioning receipt, then
    # copy only the immutable approved plan. Never copy later edits or reset them.
    _require(grant.scope.receipts.filter(actor_user_id=uid, key='investments-demo-v1:' + digest).exists(),
             'source_receipt_missing')
    account, = data['accounts']
    account.update(name='Портфель 1', broker='Брокерський рахунок')
    remap = {}
    for row in data['accounts'] + data['instruments']:
        original = row['id']
        row['id'] = remap[original] = str(uuid5(UUID(original), 'teaching-v1'))
    for row in data['events']:
        row.update(account_id=remap[row['account_id']], instrument_id=remap[row['instrument_id']])
    return data, marks


def verify_copy(uid, key, package, marks):
    target = InvestmentScope.objects.get(owner_user_id=uid, family_id=None, is_demo=False)
    account_id = package['accounts'][0]['id']
    _require(target.receipts.filter(actor_user_id=uid, key=key).exists()
             and target.accounts.count() == 1
             and target.accounts.filter(pk=account_id, owner_user_id=uid, family_id=None,
                                        archived_at=None, voided_at=None, linked_account_id=None).exists()
             and target.events.count() == 400
             and target.events.filter(account_id=account_id, owner_user_id=uid,
                                      family_id=None, deleted_at=None).count() == 400
             and target.instruments.count() == 10, 'readback_mismatch')
    _valuation(services.state(uid), package, marks)


@transaction.atomic
def perform(*, apply):
    _require(connection.vendor == 'postgresql' and settings.INVESTMENTS_REAL_ENABLED
             and not settings.INVESTMENTS_CANARY_ACTIVATION_DISABLED, 'not_available')
    # Same operator lock as activation and suspension. No target ID, handle or slot from the CLI.
    with connection.cursor() as cursor:
        cursor.execute('SELECT pg_try_advisory_xact_lock(%s, %s)', [867061, 12])
        _require(cursor.fetchone()[0], 'investments_operator_busy')
    uid = InvestmentCanaryActivation.objects.values_list('scope__owner_user_id', flat=True).get(pk=1)
    actor = TelegramUser.objects.select_for_update().get(pk=uid)
    _require(not _lock_finance_scope(actor).is_family, 'family_active')
    _require(UserAdminState.objects.select_for_update().filter(
        telegram_user_id=uid, is_blocked=False, status=UserAdminState.Status.ACTIVE,
    ).exists(), 'inactive_owner')
    _require(resolve_access(actor).get('mode') == 'active', 'inactive_subscription')
    grant = (InvestmentCanaryActivation.objects.select_for_update().select_related('identity', 'scope')
             .get(pk=1, scope__owner_user_id=uid, scope__family_id=None, scope__is_demo=True,
                  identity__telegram_user_id=uid, identity__provider=OIDC))
    ident = grant.identity
    _require(ident.subject and type(ident.profile.get('id')) is int and ident.profile['id'] == uid
             and str(ident.profile.get('preferred_username')).casefold() == HANDLES[0]
             and constant_time_compare(grant.identity_seal, identity_seal(ident)), 'identity_mismatch')
    package, marks = teaching_package(uid, grant)
    key = 'teaching-v1:1:' + grant.seed_sha256
    evidence = (uid, key, package, marks)
    scope = InvestmentScope.objects.select_for_update().filter(
        owner_user_id=uid, family_id=None, is_demo=False).first()
    if scope and scope.receipts.filter(actor_user_id=uid, key=key).exists():
        verify_copy(*evidence)
        return 'already_imported', evidence
    _require(not scope or not (scope.accounts.exists() or scope.events.exists()
                               or scope.instruments.exists() or scope.revision), 'target_not_empty')
    draft = services.prepare(uid, {'action': 'import', 'data': {'package': package}}, compact=True)
    _require(len(draft['preview']['proposed_events']) == 400, 'preview_mismatch')
    _valuation(draft['preview'], package, marks)
    if not apply:
        transaction.set_rollback(True)
        return 'preview_verified', None
    receipt = services.commit(uid, draft, idempotency_key=key,
                              expected_actor_created_at=actor.created_at.isoformat(), compact=True)
    _require(receipt.get('confirmed'), 'import_incomplete')
    verify_copy(*evidence)
    return 'import_verified', evidence


class Command(BaseCommand):
    help = 'Preview the first teaching plan. Only an explicit confirmation writes to the empty personal ledger.'
    requires_system_checks = []

    def add_arguments(self, parser):
        parser.add_argument('--confirm', default='')

    def handle(self, *args, **options):
        _require(options['confirm'] in ('', 'copy-teaching-1-400'), 'invalid_confirmation')
        try:
            with localcontext() as ctx:
                ctx.prec = 64
                result, evidence = perform(apply=bool(options['confirm']))
                if evidence:
                    # Re-read the ordinary ledger after the write transaction has committed.
                    verify_copy(*evidence)
        except (OSError, DatabaseError, ValueError, TypeError, KeyError, ArithmeticError, DomainError,
                TelegramUser.DoesNotExist, InvestmentScope.DoesNotExist, InvestmentCanaryActivation.DoesNotExist):
            raise CommandError('teaching_import_refused') from None
        self.stdout.write(result)
