from datetime import timedelta

from django.contrib.sessions.middleware import SessionMiddleware
from django.http import HttpResponse
from django.test import RequestFactory, TestCase, override_settings
from django.utils import timezone

from common.test_helpers import ensure_telegram_user_table
from miniapp.auth import BROWSER_AUTH_MODE, SESSION_RECORD_TOKEN_KEY, login_session, logout_session
from miniapp.telegram_oidc import TELEGRAM_OIDC_AUTH_MODE
from users.models import TelegramUser, UserAdminState, UserAuthIdentity, UserAuthSession


@override_settings(INVESTMENTS_CANARY_ENABLED=True, INVESTMENTS_CANARY_TELEGRAM_IDS=[90101, 90102])
class InvestmentsCanaryAccessTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        ensure_telegram_user_table()
        cls.testers = [TelegramUser.objects.create(tg_user_id=i) for i in (90101, 90102, 90103)]
        cls.identities = [
            UserAuthIdentity.objects.create(
                telegram_user=user,
                provider=UserAuthIdentity.Provider.TELEGRAM_OIDC,
                subject=f'oidc-test-{user.pk}',
                first_authenticated_at=timezone.now(),
                last_authenticated_at=timezone.now(),
            ) for user in cls.testers
        ]

    def request(self, user=None, identity=None, auth_mode=TELEGRAM_OIDC_AUTH_MODE):
        request = RequestFactory().get('/app/')
        SessionMiddleware(lambda request: HttpResponse()).process_request(request)
        if user is not None:
            login_session(request, user, identity=identity, auth_mode=auth_mode)
        return request

    def actor(self, request):
        from miniapp.investments_canary_access import authorized_canary_actor

        return authorized_canary_actor(request)

    def test_only_two_oidc_authenticated_testers_are_admitted(self):
        self.assertIsNone(self.actor(self.request()))
        for user, identity in zip(self.testers[:2], self.identities[:2]):
            self.assertEqual(self.actor(self.request(user, identity)), user)
        self.assertIsNone(self.actor(self.request(self.testers[2], self.identities[2])))

    @override_settings(INVESTMENTS_CANARY_TELEGRAM_IDS=(90102,))
    def test_individual_stage_admits_only_configured_tracked_actor(self):
        self.assertEqual(self.actor(self.request(self.testers[1], self.identities[1])), self.testers[1])
        self.assertIsNone(self.actor(self.request(self.testers[1])))
        self.assertIsNone(self.actor(self.request(self.testers[0], self.identities[0])))
        self.assertIsNone(self.actor(self.request(self.testers[2], self.identities[2])))

    def test_ordinary_tracked_browser_and_telegram_sessions_are_admitted(self):
        from miniapp.auth import TELEGRAM_AUTH_MODE
        for mode in (BROWSER_AUTH_MODE, TELEGRAM_AUTH_MODE):
            for user in self.testers[:2]:
                with self.subTest(mode=mode, user=user.pk):
                    self.assertEqual(self.actor(self.request(user, auth_mode=mode)), user)

    def test_billing_canary_and_unknown_auth_modes_are_denied(self):
        for mode in ('production_canary', 'dev', ''):
            self.assertIsNone(self.actor(self.request(self.testers[0], auth_mode=mode)))

    def test_oidc_requires_bound_identity(self):
        user, identity = self.testers[0], self.identities[0]
        self.assertIsNone(self.actor(self.request(user)))
        self.assertIsNone(self.actor(self.request(user, self.identities[1])))
        identity.provider = UserAuthIdentity.Provider.TELEGRAM_MINIAPP
        identity.save(update_fields=['provider'])
        self.assertIsNone(self.actor(self.request(user, identity)))

    def test_session_revocation_and_expiry_take_effect(self):
        user, identity = self.testers[0], self.identities[0]
        request = self.request(user, identity)
        self.assertEqual(self.actor(request), user)
        token = request.session[SESSION_RECORD_TOKEN_KEY]
        logout_session(request)
        # A saved session presented after server-side revocation must still be denied.
        request = self.request()
        from miniapp.auth import SESSION_AUTH_MODE_KEY, SESSION_USER_ID_KEY

        request.session[SESSION_RECORD_TOKEN_KEY] = token
        request.session[SESSION_AUTH_MODE_KEY] = TELEGRAM_OIDC_AUTH_MODE
        request.session[SESSION_USER_ID_KEY] = user.pk
        self.assertIsNone(self.actor(request))
        request = self.request(user, identity)
        UserAuthSession.objects.filter(telegram_user=user, revoked_at__isnull=True).update(
            expires_at=timezone.now() - timedelta(seconds=1)
        )
        self.assertIsNone(self.actor(request))

    def test_administrative_block_takes_effect(self):
        user, identity = self.testers[0], self.identities[0]
        request = self.request(user, identity)
        self.assertEqual(self.actor(request), user)
        state = UserAdminState.objects.create(telegram_user=user, is_blocked=True)
        self.assertIsNone(self.actor(request))
        state.is_blocked = False
        for status in (UserAdminState.Status.BANNED, UserAdminState.Status.INACTIVE):
            state.status = status
            state.save(update_fields=['status', 'is_blocked'])
            self.assertIsNone(self.actor(request))

    def test_kill_switch_and_invalid_cohorts_fail_closed(self):
        request = self.request(self.testers[0], self.identities[0])
        with override_settings(INVESTMENTS_CANARY_ENABLED=False):
            self.assertIsNone(self.actor(request))
        for invalid in ([], [0], [True], ['90101'], [90101, 90101], [90101, 0], ['90101', '90102'], [90101, 90102, 90103]):
            with self.subTest(invalid=invalid), override_settings(INVESTMENTS_CANARY_TELEGRAM_IDS=invalid):
                self.assertIsNone(self.actor(request))
