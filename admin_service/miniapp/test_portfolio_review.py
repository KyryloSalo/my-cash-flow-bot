"""One-time teaching portfolio on a disposable PostgreSQL database only."""
from datetime import timedelta
from decimal import localcontext
from hashlib import sha256
from io import StringIO

from django.core.management import CommandError, call_command
from django.db import connection
from django.test import TestCase, override_settings
from django.utils import timezone

from accounts.models import Account
from investments.canary_identity import identity_seal
from investments.management.commands.investments_activation import HANDLES, SEED_PATH, _seed
from investments.management.commands.provision_investments_demo import _provision
from investments.models import InvestmentScope, InvestmentCanaryActivation, InvestmentAccount
from investments.tests.finance_fixtures import ensure_finance_schema
from investments.tests.test_provision_demo import ProvisioningFixture
from subscriptions.models import Subscription
from transactions.models import Transaction
from users.models import UserAuthIdentity


@override_settings(INVESTMENTS_REAL_ENABLED=True, INVESTMENTS_CANARY_ENABLED=False,
                   INVESTMENTS_CANARY_ACTIVATION_DISABLED=False, INVESTMENTS_CANARY_TELEGRAM_IDS=())
class TeachingPortfolio(ProvisioningFixture, TestCase):
    @classmethod
    def setUpClass(cls):
        ensure_finance_schema()
        super().setUpClass()

    ids = (881201, 881202)

    def setUp(self):
        super().setUp()
        now = timezone.now()
        for uid, handle in zip(self.ids, HANDLES):
            UserAuthIdentity.objects.filter(telegram_user_id=uid).update(
                profile={'id': uid, 'preferred_username': handle})
            Subscription.objects.create(user_id=uid, status='active', source='payment',
                                        started_at=now, expires_at=now + timedelta(days=5))

    def provision(self, slot):
        uid = self.ids[slot - 1]
        ident = UserAuthIdentity.objects.get(telegram_user_id=uid)
        digest = sha256(SEED_PATH.read_bytes()).hexdigest()
        with localcontext() as ctx:
            ctx.prec = 64
            actors, packages, marks = _seed(self.ids, digest)
            _provision(actors[slot-1:slot], packages[slot-1:slot], marks, digest, apply=True)
        scope = InvestmentScope.objects.get(owner_user_id=uid, is_demo=True)
        InvestmentCanaryActivation.objects.create(pk=slot, scope=scope, identity=ident,
                                                  identity_seal=identity_seal(ident), seed_sha256=digest)
        return scope

    def run_copy(self, apply=True):
        out = StringIO()
        args = ['--confirm', 'copy-teaching-1-400'] if apply else []
        call_command('import_teaching_portfolio', *args, stdout=out)
        return out.getvalue().strip()

    def test_private_demo_into_regular_portfolio_is_atomic_and_idempotent(self):
        original = self.provision(1)
        # Real demo ledgers can have advanced past the initial provisioning revision.
        original.accounts.update(name='Edited demo')
        original.revision += 1
        original.save(update_fields=['revision'])
        prior_revision = original.revision
        cash = list(Account.objects.order_by('pk').values_list('pk', 'balance'))
        journal = Transaction.all_objects.count()
        events = list(original.events.order_by('pk').values())
        real = InvestmentScope.objects.get(owner_user_id=self.ids[0], is_demo=False)
        self.assertEqual(self.run_copy(apply=False), 'preview_verified')
        self.assertFalse(real.accounts.exists())
        self.assertFalse(real.events.exists())
        self.assertEqual(self.run_copy(), 'import_verified')
        self.assertEqual(self.run_copy(), 'already_imported')
        self.assertEqual(real.accounts.get().name, 'Портфель 1')
        self.assertEqual(real.instruments.count(), 10)
        self.assertEqual(real.events.filter(kind='buy').count(), 320)
        self.assertEqual(real.events.filter(kind='sell').count(), 80)
        self.assertEqual(real.events.count(), 400)
        self.assertEqual(list(original.events.order_by('pk').values()), events)
        original.refresh_from_db()
        self.assertEqual(original.revision, prior_revision)
        self.assertEqual(original.accounts.get().name, 'Edited demo')
        self.assertEqual(list(Account.objects.order_by('pk').values_list('pk', 'balance')), cash)
        self.assertEqual(Transaction.all_objects.count(), journal)
        self.assertFalse(InvestmentScope.objects.get(owner_user_id=self.ids[1], is_demo=False).events.exists())

    def test_never_select_second_slot_or_changed_identity(self):
        self.provision(2)
        with self.assertRaisesRegex(CommandError, 'teaching_import_refused'):
            self.run_copy()
        with self.assertRaisesRegex(CommandError, 'invalid_confirmation'):
            call_command('import_teaching_portfolio', '--confirm', 'copy-teaching-2-400')
        self.provision(1)
        InvestmentCanaryActivation.objects.filter(pk=1).update(identity_seal='changed')
        with self.assertRaisesRegex(CommandError, 'identity_mismatch'):
            self.run_copy()
        self.assertFalse(InvestmentAccount.objects.filter(scope__is_demo=False).exists())

    def test_never_copy_to_existing_or_shared_portfolio(self):
        self.provision(1)
        uid = self.ids[0]
        real = InvestmentScope.objects.get(owner_user_id=uid, is_demo=False)
        InvestmentAccount.objects.create(scope=real, owner_user_id=uid, name='Existing', cash_mode='incomplete')
        with self.assertRaisesRegex(CommandError, 'target_not_empty'):
            self.run_copy()
        with connection.cursor() as cursor:
            cursor.execute("""INSERT INTO families (name,owner_user_id,status,created_at,updated_at)
                              VALUES ('Test',%s,'active',now(),now()) RETURNING id""", [uid])
            cursor.execute("""INSERT INTO family_members (family_id,user_id,role,status,joined_at,created_at,updated_at)
                              VALUES (%s,%s,'owner','active',now(),now(),now())""", [cursor.fetchone()[0], uid])
        with self.assertRaisesRegex(CommandError, 'family_active'):
            self.run_copy()
        self.assertFalse(real.events.exists())
        self.assertEqual(real.accounts.get().name, 'Existing')
        self.assertFalse(InvestmentScope.objects.filter(family_id__isnull=False).exists())

    def test_post_write_validation_error_rolls_back_all_rows(self):
        from unittest.mock import patch
        self.provision(1)
        target = InvestmentScope.objects.get(owner_user_id=self.ids[0], is_demo=False)
        with patch('investments.management.commands.import_teaching_portfolio.verify_copy',
                   side_effect=CommandError('readback_mismatch')):
            with self.assertRaisesRegex(CommandError, 'readback_mismatch'):
                self.run_copy()
        self.assertFalse(target.events.exists() or target.accounts.exists()
                         or target.instruments.exists() or target.receipts.exists())

    def test_refuse_changed_seed_or_missing_original_receipt(self):
        demo = self.provision(1)
        grant = InvestmentCanaryActivation.objects.get(pk=1)
        InvestmentCanaryActivation.objects.filter(pk=1).update(seed_sha256='0' * 64)
        with self.assertRaisesRegex(CommandError, 'source_mismatch'):
            self.run_copy()
        grant.save(update_fields=['seed_sha256'])
        demo.receipts.update(key='different-receipt')
        with self.assertRaisesRegex(CommandError, 'source_receipt_missing'):
            self.run_copy()
        self.assertFalse(InvestmentAccount.objects.filter(scope__is_demo=False).exists())
