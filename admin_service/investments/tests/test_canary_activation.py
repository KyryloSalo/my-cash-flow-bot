import hashlib
import json
from datetime import timedelta
from io import StringIO
from unittest.mock import patch

from django.core.management import CommandError, call_command
from django.db import IntegrityError
from django.test import RequestFactory, TestCase, override_settings
from django.contrib.sessions.middleware import SessionMiddleware
from django.http import HttpResponse
from django.utils import timezone

from accounts.models import Account
from investments.models import InvestmentCanaryActivation, InvestmentScope
from investments.tests.test_provision_demo import ProvisioningFixture
from miniapp.auth import BROWSER_AUTH_MODE, PRODUCTION_CANARY_AUTH_MODE, TELEGRAM_AUTH_MODE, login_session
from miniapp.investments_canary_access import authorized_canary_actor
from miniapp.telegram_oidc import TELEGRAM_OIDC_AUTH_MODE
from transactions.models import Transaction
from users.models import TelegramUser, UserAuthIdentity, UserAuthSession


@override_settings(INVESTMENTS_CANARY_ENABLED=False, INVESTMENTS_CANARY_TELEGRAM_IDS=())
class ProtectedActivationTests(ProvisioningFixture, TestCase):
    def setUp(self):
        super().setUp()
        self.identity = UserAuthIdentity.objects.get(telegram_user_id=881202)
        self.identity.profile = {'id': 881202, 'preferred_username': 'salesssales'}
        self.identity.save(update_fields=['profile'])
        self.bundle.pop('cohort')
        self.bundle['plans'] = self.bundle['plans'][1:]
        self.bundle_bytes = json.dumps(self.bundle, separators=(',', ':')).encode('utf8')
        self.bundle_path.write_bytes(self.bundle_bytes)
        self.digest = hashlib.sha256(self.bundle_bytes).hexdigest()

    def call(self, action='status', *, binding='', digest=None, uid='881202'):
        output = StringIO()
        with patch('investments.management.commands.investments_activation.SEED_PATH', self.bundle_path):
            call_command('investments_activation', '--action', action,
                         '--telegram-id', uid,
                         '--seed-sha256', digest or self.digest, '--binding', binding, stdout=output)
        return json.loads(output.getvalue())

    def request(self, uid, mode=TELEGRAM_OIDC_AUTH_MODE):
        req = RequestFactory().get('/app/investments/')
        SessionMiddleware(lambda request: HttpResponse()).process_request(req)
        login_session(req, TelegramUser.objects.get(pk=uid), auth_mode=mode,
                      identity=UserAuthIdentity.objects.get(telegram_user_id=uid) if mode == TELEGRAM_OIDC_AUTH_MODE else None)
        return req

    def test_protected_activation_is_scoped_atomic_and_reversible(self):
        own = self.request(881202)
        partner = self.request(881201)
        self.assertIsNone(authorized_canary_actor(own))
        wallets = list(Account.objects.order_by('pk').values())
        real_scopes = list(InvestmentScope.objects.filter(is_demo=False).order_by('pk').values())
        finance = list(Transaction.all_objects.order_by('pk').values())

        preflight = self.call()
        self.assertTrue(preflight['identity_verified'])
        self.assertFalse(preflight['enabled'])
        self.assertRegex(preflight['binding'], r'^[0-9a-f]{64}$')
        self.assertFalse(InvestmentScope.objects.filter(is_demo=True).exists())
        result = self.call('activate', binding=preflight['binding'])
        self.assertTrue(result['enabled'])
        self.assertNotIn('binding', result)
        demo = InvestmentScope.objects.get(is_demo=True)
        self.assertEqual((demo.owner_user_id, demo.events.count()), (881202, 400))
        self.assertEqual(self.call('activate', binding=preflight['binding'])['status'], 'already_active')
        self.assertEqual(authorized_canary_actor(own).pk, 881202)
        self.assertIsNone(authorized_canary_actor(partner))
        self.assertIsNone(authorized_canary_actor(self.request(881202, PRODUCTION_CANARY_AUTH_MODE)))
        with self.settings(INVESTMENTS_CANARY_ACTIVATION_DISABLED=True):
            self.assertIsNone(authorized_canary_actor(own))
        self.assertFalse(self.call('disable')['enabled'])
        output = StringIO()
        call_command('investments_activation', '--action', 'status', stdout=output)
        self.assertEqual(json.loads(output.getvalue()), {'status': 'disabled', 'enabled': False})
        self.assertIsNone(authorized_canary_actor(own))
        self.assertEqual(demo.events.count(), 400)
        self.assertEqual(wallets, list(Account.objects.order_by('pk').values()))
        self.assertEqual(real_scopes, list(InvestmentScope.objects.filter(is_demo=False).order_by('pk').values()))
        self.assertEqual(finance, list(Transaction.all_objects.order_by('pk').values()))

    def test_cannot_activate_a_different_numeric_account(self):
        proof = self.call()['binding']
        self.assertFalse(self.call(uid='881201')['identity_verified'])
        for uid in ('881201', '', '9223372036854775808'):
            with self.subTest(uid=uid), self.assertRaises(CommandError):
                self.call('activate', uid=uid, binding=proof)
        self.assertFalse(InvestmentScope.objects.filter(is_demo=True).exists())
        self.assertFalse(InvestmentCanaryActivation.objects.exists())

    def test_grant_write_failure_rolls_back_demo_import(self):
        proof = self.call()['binding']
        with patch.object(InvestmentCanaryActivation.objects, 'create', side_effect=IntegrityError), self.assertRaises(CommandError):
            self.call('activate', binding=proof)
        self.assertFalse(InvestmentScope.objects.filter(is_demo=True).exists())
        self.assertFalse(InvestmentCanaryActivation.objects.exists())

    def test_unconfirmed_or_revoked_identity_and_wrong_seed_cannot_write(self):
        approved = self.call()['binding']
        with self.assertRaises(CommandError):
            self.call('activate', binding='a' * 64)
        with self.assertRaises(CommandError):
            self.call('activate', binding=approved, digest='0' * 64)
        TelegramUser.objects.filter(pk=881202).update(created_at=timezone.now() - timedelta(days=7))
        with self.assertRaises(CommandError):
            self.call('activate', binding=approved)
        current = self.call()['binding']
        UserAuthSession.objects.filter(identity=self.identity).update(revoked_at=timezone.now())
        self.assertFalse(self.call()['identity_verified'])
        with self.assertRaises(CommandError):
            self.call('activate', binding=current)
        self.assertFalse(InvestmentScope.objects.filter(is_demo=True).exists())

    def test_ambiguous_recent_identity_refuses_activation(self):
        other = UserAuthIdentity.objects.get(telegram_user_id=881201)
        other.profile = {'id': 881201, 'preferred_username': 'salesssales'}
        other.save(update_fields=['profile'])
        self.assertFalse(self.call()['identity_verified'])
        with self.assertRaises(CommandError):
            self.call('activate', binding='a' * 64)
        self.assertFalse(InvestmentScope.objects.filter(is_demo=True).exists())


@override_settings(INVESTMENTS_CANARY_ENABLED=False, INVESTMENTS_CANARY_TELEGRAM_IDS=())
class ProtectedPairActivationTests(ProvisioningFixture, TestCase):
    request = ProtectedActivationTests.request

    def setUp(self):
        super().setUp()
        for uid, handle in ((881201, 'bimkas2'), (881202, 'salesssales')):
            UserAuthIdentity.objects.filter(telegram_user_id=uid).update(
                profile={'id': uid, 'preferred_username': handle})
        self.bundle.pop('cohort')
        self.digest = self.write_bundle()

    def operate(self, action, binding='', *, ids='881201,881202'):
        out = StringIO()
        with patch('investments.management.commands.investments_activation.SEED_PATH', self.bundle_path):
            call_command('investments_activation', '--action', action, '--telegram-id', ids,
                         '--seed-sha256', self.digest, '--binding', binding, stdout=out)
        return json.loads(out.getvalue())

    def test_pair_activates_two_separate_demos_and_disable_preserves_ledgers(self):
        testers = [self.request(uid) for uid in (881201, 881202)]
        outsider = self.request(881201, PRODUCTION_CANARY_AUTH_MODE)
        wallets = list(Account.objects.order_by('pk').values())
        preflight = self.operate('status')
        self.assertEqual(preflight['status'], 'ready')
        self.assertFalse(InvestmentScope.objects.filter(is_demo=True).exists())
        self.assertTrue(self.operate('activate', preflight['binding'])['enabled'])
        self.assertEqual(self.operate('status')['status'], 'active')
        self.assertEqual(self.operate('activate', preflight['binding'])['status'], 'already_active')
        self.assertEqual([authorized_canary_actor(req).pk for req in testers], [881201, 881202])
        self.assertIsNone(authorized_canary_actor(outsider))
        demos = list(InvestmentScope.objects.filter(is_demo=True).order_by('owner_user_id'))
        self.assertEqual([(s.owner_user_id, s.events.count()) for s in demos], [(881201, 400), (881202, 400)])
        self.assertNotEqual(demos[0].accounts.get().pk, demos[1].accounts.get().pk)
        self.assertEqual(wallets, list(Account.objects.order_by('pk').values()))
        self.assertEqual(InvestmentCanaryActivation.objects.count(), 2)
        self.assertFalse(self.operate('disable')['enabled'])
        self.assertTrue(all(authorized_canary_actor(req) is None for req in testers))
        self.assertEqual([scope.events.count() for scope in demos], [400, 400])

    def test_partner_without_live_verification_blocks_the_whole_operation(self):
        phase = self.operate('status')
        self.assertEqual(phase['status'], 'ready')
        with self.assertRaises(CommandError):
            self.operate('activate', phase['binding'], ids='881202,881202')
        UserAuthSession.objects.filter(telegram_user_id=881201).update(revoked_at=timezone.now())
        self.assertEqual(self.operate('status')['status'], 'identity_not_verified')
        with self.assertRaises(CommandError):
            self.operate('activate', phase['binding'])
        self.assertFalse(InvestmentScope.objects.filter(is_demo=True).exists())
        self.assertFalse(InvestmentCanaryActivation.objects.exists())

    def test_existing_ordinary_sessions_without_oidc_open_both_demos(self):
        UserAuthSession.objects.all().delete()
        UserAuthIdentity.objects.all().delete()
        for uid, username in ((881201, 'bimkas2'), (881202, 'salesssales')):
            TelegramUser.objects.filter(pk=uid).update(username=username, created_at=timezone.now() - timedelta(days=7))
        requests = [self.request(881201, TELEGRAM_AUTH_MODE), self.request(881202, BROWSER_AUTH_MODE)]
        UserAuthSession.objects.update(created_at=timezone.now() - timedelta(days=3),
                                       expires_at=timezone.now() + timedelta(days=1))
        ready = self.operate('status')
        self.assertEqual(ready['status'], 'ready')
        self.assertTrue(self.operate('activate', ready['binding'])['enabled'])
        self.assertEqual([authorized_canary_actor(req).pk for req in requests], [881201, 881202])
        self.assertEqual(self.operate('status')['status'], 'active')
        UserAuthSession.objects.filter(telegram_user_id=881202).update(revoked_at=timezone.now())
        self.assertIsNone(authorized_canary_actor(requests[1]))
        self.assertEqual(authorized_canary_actor(requests[0]).pk, 881201)
        TelegramUser.objects.filter(pk=881201).update(created_at=timezone.now())
        self.assertIsNone(authorized_canary_actor(requests[0]))

    def test_second_grant_failure_rolls_back_both_new_demos(self):
        ready = self.operate('status')
        original = InvestmentCanaryActivation.objects.create

        def fail_second(**kwargs):
            if kwargs['pk'] == 2:
                raise IntegrityError('fixture second write failure')
            return original(**kwargs)

        with patch.object(InvestmentCanaryActivation.objects, 'create', side_effect=fail_second), self.assertRaises(CommandError):
            self.operate('activate', ready['binding'])
        self.assertFalse(InvestmentCanaryActivation.objects.exists())
        self.assertFalse(InvestmentScope.objects.filter(is_demo=True).exists())
