"""Real-browser canary mode navigation with isolated synthetic identity."""
from pathlib import Path
from datetime import timedelta, timezone as utc_timezone
from decimal import Decimal
import os
from unittest.mock import patch

from django.conf import settings
from django.contrib.sessions.middleware import SessionMiddleware
from django.contrib.staticfiles.testing import StaticLiveServerTestCase
from django.http import HttpResponse
from django.test import RequestFactory, override_settings
from django.utils import timezone
from playwright.sync_api import sync_playwright, expect

from accounts.models import Account
from categories.models import Category
from investments.models import InvestmentAccount, InvestmentEvent, InvestmentScope
from miniapp.auth import BROWSER_AUTH_MODE, login_session
from subscriptions.models import Subscription
from users.models import TelegramUser, UserAdminState


@override_settings(
    DEBUG=True, ALLOWED_HOSTS=['localhost', '127.0.0.1', 'testserver'],
    SECURE_SSL_REDIRECT=False, SESSION_COOKIE_SECURE=False, CSRF_COOKIE_SECURE=False,
    MINIAPP_DEV_TG_USER_ID=None, TELEGRAM_BOT_TOKEN='',
    INVESTMENTS_CANARY_ENABLED=True, INVESTMENTS_CANARY_TELEGRAM_IDS=[90101, 90102],
    INVESTMENTS_CANARY_ACTIVATION_DISABLED=False,
)
class CanaryModeBrowserAcceptance(StaticLiveServerTestCase):
    @classmethod
    def setUpClass(cls):
        from investments.tests.finance_fixtures import ensure_finance_schema
        ensure_finance_schema()
        super().setUpClass()

    def setUp(self):
        now = timezone.now()
        self.users = []
        for uid in (90101, 90102, 90103):
            user = TelegramUser.objects.create(tg_user_id=uid, lang='uk', base_currency='UAH',
                onboarding_completed=True, onboarding_version=3, start_date=timezone.localdate()-timedelta(days=30))
            Subscription.objects.create(user=user, status='active', source='system', started_at=now, expires_at=now+timedelta(days=7))
            UserAdminState.objects.update_or_create(telegram_user=user, defaults={
                'status': UserAdminState.Status.ACTIVE, 'subscription_status': UserAdminState.SubscriptionStatus.PAID,
                'access_scope': UserAdminState.AccessScope.PERSONAL_FULL, 'access_source': 'test', 'is_blocked': False,
            })
            Account.objects.create(tg_user=user, label='Основний', currency='UAH', account_type='main',
                starting_balance=Decimal('0'), balance=Decimal('1000'), is_active=True,
                created_at=now, updated_at=now)
            for kind, name in (('income','Зарплата'), ('expense','Продукти')):
                Category.objects.create(tg_user=user,user=user,kind=kind,type=kind,name=name,aliases=[],
                    source='manual',is_active=True,sort_order=1,created_at=now,updated_at=now)
            for demo in (True, False):
                scope = InvestmentScope.objects.create(owner_user_id=user.pk, is_demo=demo)
                InvestmentAccount.objects.create(scope=scope, owner_user_id=user.pk, cash_mode='incomplete',
                    name=('ДЕМО · Портфель ' if demo else 'Real ') + str(len(self.users) + 1),
                    broker='DEMO USD' if demo else 'Broker')
            self.users.append(user)

    def session_cookie(self, user):
        request = RequestFactory().get('/app/')
        SessionMiddleware(lambda request: HttpResponse()).process_request(request)
        login_session(request, user, auth_mode=BROWSER_AUTH_MODE)
        request.session.save()
        return {'name': settings.SESSION_COOKIE_NAME, 'value': request.session.session_key,
                'url': self.live_server_url}

    def ledger(self):
        return (list(Account.objects.order_by('pk').values_list('pk', 'balance')),
                list(InvestmentScope.objects.order_by('pk').values_list('pk', 'revision')),
                InvestmentEvent.objects.count(), InvestmentAccount.objects.count())

    def test_mode_navigation(self):
        sessions = [self.session_cookie(user) for user in self.users]
        before = self.ledger()
        with sync_playwright() as pw:
            for engine in (pw.chromium, pw.webkit):
                browser = engine.launch(headless=True)
                try:
                    for width, actor in ((390, 0), (320, 1), (1440, 0), (360, 2)):
                        self.journey(browser, engine.name, width, actor, sessions[actor])
                finally:
                    browser.close()
        self.assertEqual(before, self.ledger())
        print('MODE ledger unchanged', flush=True)

    def test_authenticated_intraday_chart_uses_server_response_not_daily_carried_points(self):
        """Synthetic timestamps through real authenticated /state and shipped PWA."""
        from investments import services
        before = self.ledger()
        owner = self.users[0]
        account = InvestmentAccount.objects.get(scope__owner_user_id=owner.pk, scope__is_demo=True)
        cookie = self.session_cookie(owner)
        now = timezone.now().astimezone(utc_timezone.utc).replace(second=0, microsecond=0)
        first, last = now - timedelta(minutes=20), now - timedelta(minutes=10)
        original = services.market_valuations

        def synthetic_intraday(projection):
            data = original(projection)
            data['portfolio_intraday'] = {
                'status': 'available', 'currency': 'USD', 'interpolated': False,
                'start': (now - timedelta(hours=24)).isoformat(), 'end': now.isoformat(),
                'points': [
                    {'time': first.isoformat(), 'account_valuations': [{'account_id': str(account.pk), 'market_value_usd': '100'}]},
                    {'time': last.isoformat(), 'account_valuations': [{'account_id': str(account.pk), 'market_value_usd': '110'}]},
                ],
            }
            return data

        with patch.object(services, 'market_valuations', side_effect=synthetic_intraday), sync_playwright() as pw:
            browser = pw.chromium.launch(headless=True, args=['--disable-gpu'])
            context = browser.new_context(viewport={'width': 390, 'height': 844}, is_mobile=True,
                                          has_touch=True, service_workers='block', timezone_id='Europe/Istanbul')
            try:
                context.add_cookies([cookie])
                page = context.new_page()
                errors = []
                page.on('pageerror', lambda error: errors.append(type(error).__name__))
                page.route('**/*', lambda route: route.continue_() if route.request.url.startswith(
                    self.live_server_url + '/') else route.abort())
                page.goto(self.live_server_url + '/app/?source=pwa', wait_until='networkidle')
                expect(page.locator('#appModeSwitch')).to_be_visible()
                page.locator('#modeInvestmentsLink').click()
                expect(page.locator('#investmentsApp')).to_be_visible(timeout=15000)
                page.locator('[data-history-period="1"]').click()
                expect(page.locator('#mobileHistory .portfolio-area-frame')).to_be_visible()
                self.assertGreater(page.locator('#mobileHistory .portfolio-area-canvas canvas').count(), 0)
                self.assertIn('USD', page.locator('#mobileHistory .portfolio-area-scrub').get_attribute('aria-valuetext'))
                page.locator('[data-history-period="all"]').click()
                self.assertFalse(errors, errors)
            finally:
                context.close()
                browser.close()
        self.assertEqual(before, self.ledger())
        print('MODE authenticated intraday synthetic fixture PASS, ledger unchanged', flush=True)

    def journey(self, browser, engine, width, actor, session):
        ctx = browser.new_context(viewport={'width': width, 'height': 844}, is_mobile=width < 500,
                                  has_touch=width < 500, service_workers='block', reduced_motion='reduce')
        ctx.add_cookies([session])
        page = ctx.new_page()
        page.set_default_timeout(8000)
        errors = []
        page.on('pageerror', lambda error: errors.append(error.name))
        page.route('**/*', lambda route: route.continue_() if route.request.url.startswith(
            self.live_server_url + '/') else route.abort())
        loc = page.locator
        folder = os.environ.get('VYDNO_NAV_CAPTURES')

        def capture(name):
            if folder:
                path = Path(folder) / f'{engine}-{width}-{name}.png'
                path.parent.mkdir(parents=True, exist_ok=True)
                page.screenshot(path=str(path), animations='disabled')

        def geometry():
            return page.evaluate("""() => ['.brand', '[data-app-mode=investments]', '[data-app-mode=finance]',
                '#notificationBell', '#settingsBtn', '.bottom-nav'].map(s => {
                  const {x,y,width,height} = document.querySelector(s).getBoundingClientRect();
                  return [x,y,width,height].map(Math.round);
                })""")

        def check_dock(labels):
            self.assertEqual(loc('.bottom-nav button span').all_text_contents(), labels)
            expect(loc('.bottom-nav [aria-current=page].is-active')).to_have_count(1)
            for svg in loc('.bottom-nav button svg').all():
                expect(svg).to_be_visible()
                self.assertGreater(svg.bounding_box()['width'], 0)
            self.assertTrue(page.evaluate('document.documentElement.scrollWidth <= innerWidth'))

        try:
            page.goto(self.live_server_url + '/app/?source=pwa', wait_until='networkidle')
            expect(loc('#dashboardApp')).to_be_visible()
            if actor == 2:
                expect(loc('#appModeSwitch')).to_be_hidden()
                expect(loc('#investmentsApp')).to_have_count(0)
                page.goto(self.live_server_url + '/app/investments/', wait_until='networkidle')
                expect(loc('#appModeSwitch')).to_be_hidden()
                expect(loc('#investmentsApp')).to_have_count(0)
                print('MODE', engine, width, 'outsider denied', flush=True)
                return
            expect(loc('#appModeSwitch')).to_be_visible()
            expect(loc('#modeInvestmentsLink')).to_have_attribute('href', '/app/investments/')
            capture('finance')
            check_dock(['Огляд', 'Гроші', 'Додати', 'Аналітика', 'Статус'])
            start = geometry()
            for target in ['money', 'add', 'analytics', 'status', 'overview']:
                loc(f'.nav-btn[data-target="{target}"]').click()
                expect(loc(f'[data-screen="{target}"].is-active')).to_be_visible()
                if target != 'overview' and width == 390:
                    page.wait_for_load_state('networkidle')
                    capture('finance-' + target)
            page.evaluate('window.modeJourney = true')
            with page.expect_response(lambda r: '/app/api/investments/state/' in r.url) as result:
                loc('#modeInvestmentsLink').click()
            self.assertEqual(result.value.status, 200)
            # The canonical private API/exports retain provenance, while the
            # authenticated PWA projects only the two exact seeded canary names.
            self.assertEqual([row['name'] for row in result.value.json()['accounts']], [f'ДЕМО · Портфель {actor + 1}'])
            expect(loc('#investmentsApp')).to_be_visible()
            expect(loc('.investment-demo-label')).to_have_count(0)
            expect(loc('#invAccountFilter')).to_contain_text(f'Портфель {actor + 1}')
            self.assertNotIn('ДЕМО', loc('#investmentScreen').inner_text())
            self.assertNotIn('Демонстраційний', loc('#investmentScreen').inner_text())
            expect(loc('[data-app-mode=investments]')).to_have_attribute('aria-pressed', 'true')
            page.wait_for_load_state('networkidle')
            capture('dashboard')
            check_dock(['Дашборд', 'Портфель', 'Додати', 'Операції', 'Податки'])
            loc('[data-history-period="1"]').click()
            expect(loc('#mobileHistory .portfolio-area-empty')).to_contain_text('внутрішньоденних котирувань')
            loc('[data-history-period="all"]').click()
            self.assertEqual(geometry(), start)
            if width == 390:
                # Background the PWA, then require a fresh gate decision before resuming.
                page.evaluate('''() => {
                    Object.defineProperty(document, 'hidden', {value: true, configurable: true});
                    document.dispatchEvent(new Event('visibilitychange'));
                }''')
                expect(loc('#appModeSwitch')).to_be_hidden()
                expect(loc('#investmentsApp')).to_be_hidden()
                pending = []
                page.route('**/app/api/investments/state/**', lambda route: pending.append(route), times=1)
                page.evaluate('''() => {
                    delete document.hidden;
                    document.dispatchEvent(new Event('visibilitychange'));
                }''')
                expect(loc('#appModeSwitch')).to_be_visible()
                expect(loc('#investmentsApp')).to_be_visible()
                expect(loc('[data-inv-nav=dashboard]')).to_have_attribute('aria-current', 'page')
                expect(loc('[data-inv-nav=add]')).to_be_disabled()
                self.assertEqual(len(pending), 1)
                pending.pop().continue_()
                expect(loc('[data-inv-nav=add]')).to_be_enabled()
            for tab in ('portfolio', 'add', 'operations', 'tax', 'dashboard', 'portfolio'):
                item = loc(f'[data-inv-nav="{tab}"]')
                item.click()
                expect(item).to_have_attribute('aria-current', 'page')
                expect(loc('#invDialog[open]' if tab == 'add' else f'[data-inv-panel="{tab}"]')).to_be_visible()
                capture(tab)
                if tab == 'tax':
                    expect(loc('.tax-coming-soon')).to_contain_text('Скоро')
                if tab == 'operations':
                    loc('#invOpenFunding').click()
                    expect(loc('[data-inv-panel=funding]')).to_be_visible()
                    expect(item).to_have_attribute('aria-current', 'page')
                    loc('[data-inv-panel=funding] [data-inv-tab=operations]').click()
            loc('[data-app-mode=finance]').click()
            expect(loc('[data-screen=overview]')).to_be_visible()
            expect(loc('#investmentsApp')).to_be_hidden()
            check_dock(['Огляд', 'Гроші', 'Додати', 'Аналітика', 'Статус'])
            loc('[data-target=money].nav-btn').click()
            loc('#modeInvestmentsLink').click()
            expect(loc('[data-inv-nav=portfolio]')).to_have_attribute('aria-current', 'page')
            loc('[data-app-mode=finance]').click()
            expect(loc('[data-screen=money]')).to_be_visible()
            self.assertTrue(page.evaluate('window.modeJourney'))
            page.goto(self.live_server_url + '/app/investments/', wait_until='networkidle')
            expect(loc('#investmentsApp')).to_be_visible()
            if width == 390:
                page.route('**/app/api/dashboard-entry', lambda route: route.fulfill(json={}))
                page.evaluate("window.dispatchEvent(new PageTransitionEvent('pageshow', {persisted: true}))")
                expect(loc('#appModeSwitch')).to_be_hidden()
                expect(loc('#investmentsApp')).to_be_hidden()
                expect(loc('[data-inv-nav]')).to_have_count(0)
            else:
                loc('[data-app-mode=finance]').click()
            expect(loc('[data-screen=overview]')).to_be_visible()
            self.assertFalse(errors, errors)
            print('MODE', engine, width, 'PASS: finance 5, investments 5, shared header, return, direct', flush=True)
        except Exception:
            capture('failure')
            print('MODE FAILED', engine, width, 'errors', errors, flush=True)
            raise
        finally:
            ctx.close()
