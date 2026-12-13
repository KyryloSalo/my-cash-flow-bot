"""Same-origin gate: synthetic tracked sessions, no provider traffic."""
from contextlib import contextmanager
from datetime import timedelta
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4
from unittest.mock import patch
from django.conf import settings
from django.contrib.sessions.middleware import SessionMiddleware
from django.http import HttpResponse
from django.test import RequestFactory, TestCase, override_settings
from django.urls import resolve
from django.utils import timezone
from common.test_helpers import ensure_telegram_user_table
from miniapp.auth import BROWSER_AUTH_MODE, TELEGRAM_AUTH_MODE, login_session
from miniapp.telegram_oidc import TELEGRAM_OIDC_AUTH_MODE
from users.models import TelegramUser, UserAuthIdentity, UserAuthSession

@override_settings(INVESTMENTS_CANARY_ENABLED=True, INVESTMENTS_CANARY_TELEGRAM_IDS=[90101, 90102])
class InvestmentsCanaryBoundaryTests(TestCase):
    @classmethod
    def setUpClass(cls):
        from investments.tests.finance_fixtures import ensure_finance_schema
        ensure_finance_schema()
        super().setUpClass()

    @classmethod
    def setUpTestData(cls):
        ensure_telegram_user_table()
        cls.users = [TelegramUser.objects.create(tg_user_id=value) for value in (90101, 90102, 90103)]

    def login(self, index=0, mode=BROWSER_AUTH_MODE):
        user = self.users[index]
        identity = None
        if mode == TELEGRAM_OIDC_AUTH_MODE:
            identity = UserAuthIdentity.objects.create(telegram_user=user,
                provider=UserAuthIdentity.Provider.TELEGRAM_OIDC, subject=f'boundary-{user.pk}',
                first_authenticated_at=timezone.now(), last_authenticated_at=timezone.now())
        request = RequestFactory().get('/app/')
        SessionMiddleware(lambda request: HttpResponse()).process_request(request)
        login_session(request, user, identity=identity, auth_mode=mode)
        request.session.save()
        self.client.cookies[settings.SESSION_COOKIE_NAME] = request.session.session_key
        return user

    def test_shareable_path_falls_back_for_signed_in_outsider(self):
        self.login(2)
        response = self.client.get('/app/investments/?user_id=90101&canary=true')
        self.assertRedirects(response, '/app/', fetch_redirect_response=False)
        self.assertIn('no-store', response['Cache-Control'])
        self.assertEqual(self.client.get('/app/api/investments/state/').status_code, 403)

    @override_settings(
        TELEGRAM_OIDC_CLIENT_ID='synthetic-client',
        TELEGRAM_OIDC_CLIENT_SECRET='synthetic-test-only',
        TELEGRAM_OIDC_REDIRECT_URI='https://example.test/app/auth/telegram/callback',
    )
    def test_shared_entry_returns_after_ordinary_login_and_rechecks_cohort(self):
        from django.test import Client
        from investments.models import InvestmentScope
        from miniapp.telegram_oidc import AuthenticatedTelegramIdentity

        for index in (0, 1, 2):
            with self.subTest(index=index):
                client = Client()
                account = self.users[index]
                InvestmentScope.objects.create(owner_user_id=account.pk, is_demo=True)
                handoff = client.get('/app/investments/', {'next': 'https://example.org/', 'user_id': 90101})
                start_url = '/app/auth/telegram/start?next=%2Fapp%2Finvestments%2F'
                self.assertContains(handoff, f'href="{start_url}"')
                self.assertNotContains(handoff, 'investmentCanary')
                self.assertIn('no-store', handoff['Cache-Control'])
                self.assertEqual(client.get('/app/api/investments/state/').status_code, 403)
                start = client.get(start_url)
                self.assertEqual(start.status_code, 302)
                state = parse_qs(urlsplit(start['Location']).query)['state'][0]
                now = int(timezone.now().timestamp())
                identity = AuthenticatedTelegramIdentity(
                    provider='telegram_oidc', subject=f'synthetic-shared-entry-{index}', tg_user_id=account.pk,
                    first_name='Fixture', last_name='', username='', claims={'iat': now, 'exp': now + 600},
                )
                with (
                    patch('miniapp.views.exchange_authorization_code', return_value=f'fixture-{uuid4()}'),
                    patch('miniapp.views.verify_id_token', return_value=identity),
                ):
                    callback = client.get('/app/auth/telegram/callback', {'state': state, 'code': 'fixture'})
                self.assertRedirects(callback, '/app/investments/', fetch_redirect_response=False)
                entry = client.get(callback['Location'])
                if index in (0, 1):
                    self.assertContains(entry, 'Мої інвестиції')
                    self.assertNotContains(entry, 'Демонстраційний портфель')
                else:
                    self.assertRedirects(entry, '/app/', fetch_redirect_response=False)
                    self.assertEqual(client.get('/app/api/investments/state/').status_code, 403)

    @override_settings(INVESTMENTS_CANARY_ENABLED=False)
    def test_disabled_share_link_uses_ordinary_app_without_a_login_handoff(self):
        self.assertRedirects(self.client.get('/app/investments/'), '/app/', fetch_redirect_response=False)

    def test_legacy_routes_are_unchanged(self):
        from miniapp import views
        self.assertIs(resolve('/app/').func, views.index)
        self.assertIs(resolve('/app/api/investments').func, views.investments)
        response = self.client.get('/app/')
        self.assertEqual(response.status_code, 200)
        self.assertTemplateNotUsed(response, 'miniapp/investments_canary.html')
        self.assertNotContains(response, 'investmentCanary')

    def test_actor_cannot_dispatch_without_demo_readiness(self):
        self.login()
        response = self.client.get('/app/api/investments/state/')
        self.assertEqual(response.status_code, 503)
        self.assertEqual(response.json()['error']['code'], 'investments_canary_demo_unavailable')
        self.assertIn('no-store', response['Cache-Control'])

    def test_ordinary_dashboard_advertises_investments_only_to_the_ready_cohort(self):
        from investments.models import InvestmentScope
        from miniapp import views

        for index, mode in ((0, BROWSER_AUTH_MODE), (1, TELEGRAM_AUTH_MODE), (2, BROWSER_AUTH_MODE)):
            with self.subTest(index=index):
                user = self.login(index, mode)
                # The entitlement must not be conferred by the URL or even by a demo row alone.
                InvestmentScope.objects.create(owner_user_id=user.pk, is_demo=True)
                with patch.object(views, 'resolve_access', return_value={'mode': 'active'}), patch.object(
                    views, 'build_bootstrap', return_value={'investments_preview': {'summary': {'existing': True}}},
                ):
                    response = self.client.get('/app/api/bootstrap', {'canary': 'true', 'user_id': 90101})
                    self.assertEqual(response.status_code, 200, response.content)
                    payload = response.json()
                    self.assertEqual(payload['investments_preview'], {'summary': {'existing': True}})
                    if index < 2:
                        self.assertEqual(payload['investments_entry_url'], '/app/investments/')
                        self.assertIn('no-store', response['Cache-Control'])
                        self.assertIn('Cookie', response['Vary'])
                        entry = self.client.get(payload['investments_entry_url'])
                        self.assertContains(entry, 'Мої інвестиції')
                        self.assertNotContains(entry, 'Демонстраційний портфель')
                    else:
                        self.assertNotIn('investments_entry_url', payload)

    def test_entry_refresh_tracks_protected_grant_without_reloading_finance(self):
        from investments.canary_identity import identity_seal
        from investments.models import InvestmentCanaryActivation, InvestmentScope
        from users.models import UserAdminState

        url = '/app/api/dashboard-entry'
        with override_settings(INVESTMENTS_CANARY_ENABLED=False), patch(
            'miniapp.views.resolve_access', return_value={'mode': 'active'},
        ), patch('miniapp.views.build_bootstrap', side_effect=AssertionError('unexpected finance reload')):
            user = self.login(0, TELEGRAM_OIDC_AUTH_MODE)
            UserAdminState.objects.create(telegram_user=user, status='active')
            identity = UserAuthIdentity.objects.get(telegram_user=user)
            scope = InvestmentScope.objects.create(owner_user_id=user.pk, is_demo=True)
            self.assertEqual(self.client.get(url).status_code, 200)
            self.assertEqual(self.client.get(url).json(), {})
            grant = InvestmentCanaryActivation.objects.create(
                id=1, identity=identity, scope=scope, identity_seal=identity_seal(identity), seed_sha256='0' * 64,
            )
            response = self.client.get(url)
            self.assertEqual(response.json(), {'investments_entry_url': '/app/investments/'})
            self.assertIn('no-store', response['Cache-Control'])
            self.assertIn('Cookie', response['Vary'])
            with override_settings(INVESTMENTS_CANARY_ACTIVATION_DISABLED=True):
                self.assertEqual(self.client.get(url).json(), {})
            grant.delete()
            denied = self.client.get(url, {'canary': 'true', 'user_id': user.pk})
            self.assertEqual(denied.json(), {})
            self.assertIn('no-store', denied['Cache-Control'])
            self.assertIn('Cookie', denied['Vary'])
            self.assertEqual(self.client.post(url).status_code, 405)

    def test_dashboard_entry_is_absent_without_demo_or_when_disabled(self):
        from investments.models import InvestmentScope
        from miniapp import views

        user = self.login()
        with patch.object(views, 'resolve_access', return_value={'mode': 'active'}), patch.object(
            views, 'build_bootstrap', return_value={},
        ):
            self.assertNotIn('investments_entry_url', self.client.get('/app/api/bootstrap').json())
            InvestmentScope.objects.create(owner_user_id=user.pk, is_demo=True)
            with override_settings(INVESTMENTS_CANARY_ENABLED=False):
                self.assertNotIn('investments_entry_url', self.client.get('/app/api/bootstrap').json())

    def test_shell_supports_usual_sessions_without_registering_worker(self):
        from miniapp import investments_canary_boundary as boundary
        @contextmanager
        def ready(actor_id):
            self.assertIn(actor_id, (90101, 90102))
            yield True
        for mode in (BROWSER_AUTH_MODE, TELEGRAM_AUTH_MODE, TELEGRAM_OIDC_AUTH_MODE):
            self.login(mode=mode)
            with patch.object(boundary, '_demo_context', ready):
                response = self.client.get('/app/investments/')
            self.assertEqual(response.status_code, 200)
            self.assertTemplateUsed(response, 'miniapp/investments_canary.html')
            self.assertContains(response, 'Мої інвестиції')
            self.assertNotContains(response, 'Демонстраційний портфель')
            self.assertContains(response, 'investments.js')
            self.assertContains(response, 'id="appModeSwitch"', count=1)
            self.assertContains(response, 'id="notificationBell"', count=1)
            self.assertContains(response, 'id="settingsBtn"', count=1)
            self.assertContains(response, 'id="dashboardApp"', count=1)
            self.assertContains(response, 'id="investmentsApp"', count=1)
            self.assertNotContains(response, 'До кабінету')
            self.assertNotContains(response, 'serviceWorker.register')
            self.assertIn('no-store', response['Cache-Control'])
            self.assertIn('Cookie', response['Vary'])
            self.assertIn('csrftoken', response.cookies)

    def test_navigation_fragment_does_not_bypass_the_private_shell_gate(self):
        from investments.models import InvestmentScope

        def fragment():
            return self.client.get('/app/investments/', HTTP_X_VYDNO_VIEW='investment-screen')

        user = self.login()
        self.assertEqual(fragment().status_code, 302)
        InvestmentScope.objects.create(owner_user_id=user.pk, is_demo=True)
        response = fragment()
        self.assertContains(response, 'id="investmentsApp"', count=1)
        self.assertNotContains(response, '<html')
        self.assertNotContains(response, 'id="invTaxForm"')
        self.assertIn('no-store', response['Cache-Control'])
        self.assertIn('Cookie', response['Vary'])
        self.login(2)
        self.assertEqual(fragment().status_code, 302)

    def test_api_handler_executes_only_inside_demo_context(self):
        from miniapp import investments_canary_boundary as boundary
        from investments import views
        user = self.login()
        active = []
        @contextmanager
        def ready(actor_id):
            active.append(actor_id)
            try:
                yield True
            finally:
                active.pop()
        def handler(request):
            self.assertEqual(active, [user.pk])
            return HttpResponse('isolated dispatch')
        with patch.object(boundary, '_demo_context', ready), patch.object(views, 'state', handler):
            response = self.client.get('/app/api/investments/state/')
        self.assertEqual(response.content, b'isolated dispatch')
        self.assertEqual(active, [])

    def test_disabled_expired_billing_and_outsider_are_denied(self):
        self.login()
        with override_settings(INVESTMENTS_CANARY_ENABLED=False):
            self.assertEqual(self.client.get('/app/api/investments/state/').status_code, 403)
            self.assertRedirects(self.client.get('/app/investments/'), '/app/', fetch_redirect_response=False)
        UserAuthSession.objects.filter(telegram_user=self.users[0]).update(expires_at=timezone.now() - timedelta(seconds=1))
        self.assertEqual(self.client.get('/app/api/investments/state/').status_code, 403)
        self.login(mode='production_canary')
        self.assertEqual(self.client.get('/app/api/investments/state/').status_code, 403)
        self.login(2)
        self.assertEqual(self.client.get('/app/api/investments/state/').status_code, 403)

    @override_settings(INVESTMENTS_TAX_INTERNAL_ENABLED=True)
    def test_methods_and_unisolated_artifacts_are_denied(self):
        from investments.models import InvestmentArtifact, InvestmentEvent, InvestmentReportJob, InvestmentScope

        user = self.login()
        demo = InvestmentScope.objects.create(owner_user_id=user.pk, is_demo=True)
        shell = self.client.get('/app/investments/')
        self.assertContains(shell, 'data-tax-enabled="false"')
        self.assertNotContains(shell, 'id="invTaxForm"')
        models = (InvestmentArtifact, InvestmentEvent, InvestmentReportJob)
        counts = [model.objects.count() for model in models]
        self.assertEqual(self.client.get('/app/api/investments/prepare/').status_code, 405)
        for method, suffix in (('post', 'tax/'), ('post', 'report/'), ('get', 'report/jobs/'),
                               ('get', 'files/00000000-0000-0000-0000-000000000001/')):
            response = getattr(self.client, method)('/app/api/investments/' + suffix)
            self.assertEqual(response.status_code, 503)
            self.assertIn('no-store', response['Cache-Control'])
        self.assertEqual([model.objects.count() for model in models], counts)
        demo.refresh_from_db()
        self.assertEqual(demo.revision, 0)

    def test_real_demo_scope_shell_prepare_commit_and_state_leave_real_scope_untouched(self):
        from investments.models import InvestmentAccount, InvestmentScope
        from subscriptions.models import Subscription
        user = self.login()
        user.onboarding_completed = True
        user.base_currency = 'UAH'
        user.lang = 'uk'
        user.save()
        Subscription.objects.create(user=user, status='active', source='system',
            started_at=timezone.now(), expires_at=timezone.now() + timedelta(days=1))
        real = InvestmentScope.objects.create(owner_user_id=user.pk, is_demo=False)
        demo = InvestmentScope.objects.create(owner_user_id=user.pk, is_demo=True)
        InvestmentAccount.objects.create(scope=real, owner_user_id=user.pk, name='Real-only', cash_mode='incomplete')
        response = self.client.get('/app/investments/')
        self.assertEqual(response.status_code, 200)
        prepared = self.client.post('/app/api/investments/prepare/', {
            'action': 'account', 'data': {'name': 'Demo-only', 'cash_mode': 'incomplete'}
        }, content_type='application/json')
        self.assertEqual(prepared.status_code, 200, prepared.content)
        self.assertFalse(InvestmentAccount.objects.filter(scope=demo).exists())
        committed = self.client.post('/app/api/investments/commit/', {
            'draft_token': prepared.json()['draft_token'], 'idempotency_key': 'demo-confirmation'
        }, content_type='application/json')
        self.assertEqual(committed.status_code, 200, committed.content)
        self.assertTrue(InvestmentAccount.objects.filter(scope=demo, name='Demo-only').exists())
        self.assertEqual(list(InvestmentAccount.objects.filter(scope=real).values_list('name', flat=True)), ['Real-only'])
        state = self.client.get('/app/api/investments/state/')
        self.assertEqual(state.status_code, 200, state.content)
        self.assertContains(state, 'Demo-only')
        self.assertNotContains(state, 'Real-only')
        real.refresh_from_db()
        self.assertEqual(real.revision, 0)

    def test_export_post_cannot_create_artifacts_or_send_telegram(self):
        self.login()
        response = self.client.post('/app/api/investments/export/', {'delivery': 'telegram'}, content_type='application/json')
        self.assertEqual(response.status_code, 405)
        self.assertIn('no-store', response['Cache-Control'])

    def test_csrf_still_blocks_writes_before_dispatch(self):
        from django.test import Client
        from investments import views
        self.login()
        client = Client(enforce_csrf_checks=True)
        client.cookies = self.client.cookies.copy()
        with patch.object(views, 'prepare') as handler:
            response = client.post('/app/api/investments/prepare/', {}, content_type='application/json')
        self.assertEqual(response.status_code, 403)
        handler.assert_not_called()

    def test_existing_worker_does_not_intercept_new_namespace(self):
        script = self.client.get('/app/sw.js').content.decode()
        self.assertIn('["/app/", "/app"].includes(url.pathname)', script)
        self.assertIn('url.pathname.startsWith("/app/api/")', script)
        self.assertNotIn('Canary: never cache', script)
