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
    fixture_user_ids = (90101, 90102, 90103)

    @classmethod
    def setUpClass(cls):
        from investments.tests.finance_fixtures import ensure_finance_schema
        ensure_finance_schema()
        super().setUpClass()

    def setUp(self):
        now = timezone.now()
        self.users = []
        for uid in self.fixture_user_ids:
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
                        with self.subTest(engine=engine.name, width=width, actor=actor):
                            self.journey(browser, engine.name, width, actor, sessions[actor])
                finally:
                    browser.close()
        self.assertEqual(before, self.ledger())
        print('MODE ledger unchanged', flush=True)

    def test_year_response_during_navigation_press(self):
        """A real annual response arriving between pointer down and up must not swallow Home."""
        session = self.session_cookie(self.users[0])
        before = self.ledger()
        with sync_playwright() as pw:
            for engine in (pw.webkit, pw.chromium):
                browser = engine.launch(headless=True)
                try:
                    for width in (390, 320, 1440):
                        with self.subTest(engine=engine.name, width=width):
                            ctx = browser.new_context(viewport={'width': width, 'height': 844},
                                is_mobile=width < 500, has_touch=width < 500,
                                service_workers='block', reduced_motion='reduce')
                            try:
                                ctx.add_cookies([session])
                                self.check_report_press(ctx.new_page(), engine.name, width)
                            finally:
                                ctx.close()
                finally:
                    browser.close()
        self.assertEqual(self.ledger(), before)

    def check_report_press(self, page, engine, width):
        held, errors, writes = [], [], []
        page.set_default_timeout(10000)
        page.on('pageerror', lambda err: errors.append(err.name))
        page.on('request', lambda r: writes.append(r.method) if '/app/api/investments/' in r.url
                and r.method not in ('GET', 'HEAD', 'OPTIONS') else None)
        page.route('**/*', lambda route: route.continue_() if route.request.url.startswith(
            self.live_server_url + '/') else route.abort())
        page.goto(self.live_server_url + '/app/?source=pwa', wait_until='networkidle')
        page.locator('#modeInvestmentsLink').click()
        app = page.locator('vydno-capital')
        nav = app.locator('footer' if width <= 800 else 'header nav')
        home = nav.locator('[data-a="page:home"]')
        tax = nav.locator('[data-a="page:tax"]')
        expect(home).to_have_attribute('aria-current', 'page')
        page.route('**/app/api/investments/state/**capital_year=1*', lambda route: held.append(route), times=1)
        with page.expect_request(lambda req: 'capital_year=1' in req.url):
            tax.click()
        expect(tax).to_have_attribute('aria-current', 'page')
        expect(app.locator('.details [role=status]')).to_be_visible()
        self.assertEqual(len(held), 1)
        pressed = home.element_handle()
        box = home.bounding_box()
        page.mouse.move(box['x'] + box['width']/2, box['y'] + box['height']/2)
        page.mouse.down()
        try:
            with page.expect_response(lambda res: 'capital_year=1' in res.url) as response:
                held.pop().continue_()
            self.assertEqual(response.value.status, 200)
            expect(app.locator('[data-a="fifo"]')).to_be_visible()
            connected = pressed.evaluate('el => el.isConnected')
        finally:
            page.mouse.up()
        active = nav.locator('[aria-current=page]').get_attribute('data-a')
        print('CAPITAL year during press', engine, width, 'connected', connected, 'active', active, flush=True)
        self.assertTrue(connected, 'Annual response replaced the pressed Home control')
        expect(home).to_have_attribute('aria-current', 'page')
        expect(nav.locator('[aria-current=page]')).to_have_count(1)
        expect(app.locator('.hero')).to_be_visible()
        self.assertEqual(errors, [])
        self.assertEqual(writes, [])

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
                writes = []
                page.on('request', lambda request: writes.append(request.method) if
                        '/app/api/investments/' in request.url and request.method not in ('GET', 'HEAD', 'OPTIONS') else None)
                page.on('pageerror', lambda error: errors.append(type(error).__name__))
                page.route('**/*', lambda route: route.continue_() if route.request.url.startswith(
                    self.live_server_url + '/') else route.abort())
                page.goto(self.live_server_url + '/app/?source=pwa', wait_until='networkidle')
                expect(page.locator('#appModeSwitch')).to_be_visible()
                with page.expect_response(lambda r: '/app/api/investments/state/' in r.url) as response:
                    page.locator('#modeInvestmentsLink').click()
                self.assertEqual(response.value.status, 200)
                intraday = response.value.json()['portfolio_intraday']
                self.assertEqual([row['time'] for row in intraday['points']],
                                 [first.isoformat(), last.isoformat()])
                self.assertFalse(intraday['interpolated'])
                app = page.locator('vydno-capital')
                expect(app).to_be_visible(timeout=15000)
                app.locator('[data-a="range:home:0"]').click()
                expect(app.locator('[data-a="range:home:0"]')).to_have_attribute('aria-pressed', 'true')
                chart = app.locator('.hero .chart')
                expect(chart).to_be_visible()
                expect(chart.locator('svg')).to_have_attribute('aria-label',
                    f'Історія: {first.isoformat()} · 100,00\u00a0USD — {last.isoformat()} · 110,00\u00a0USD')
                self.assertGreater(chart.locator('svg path[stroke-width="2.45"]').count(), 0)
                chart.press('Home')
                expect(chart.locator('.tip')).to_be_visible()
                expect(chart.locator('.tip')).to_have_text(f'{first.isoformat()} · 100,00 USD')
                chart.press('End')
                expect(chart.locator('.tip')).to_have_text(f'{last.isoformat()} · 110,00 USD')
                chart.press('Escape')
                expect(chart.locator('.tip')).not_to_be_visible()
                app.locator('[data-a="range:home:5"]').click()
                expect(app.locator('[data-a="range:home:5"]')).to_have_attribute('aria-pressed', 'true')
                self.assertFalse(errors, errors)
            finally:
                context.close()
                browser.close()
                self.assertFalse(writes, 'Chart navigation must not send investment write requests')
        self.assertEqual(before, self.ledger())
        print('MODE authenticated intraday synthetic fixture PASS, ledger unchanged', flush=True)

    def journey(self, browser, engine, width, actor, session):
        ctx = browser.new_context(viewport={'width': width, 'height': 844}, is_mobile=width < 500,
                                  has_touch=width < 500, service_workers='block', reduced_motion='reduce')
        ctx.add_cookies([session])
        page = ctx.new_page()
        page.set_default_timeout(8000)
        errors = []
        writes = []
        page.on('request', lambda request: writes.append(request.method) if
                '/app/api/investments/' in request.url and request.method not in ('GET', 'HEAD', 'OPTIONS') else None)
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
                expect(loc('vydno-capital')).to_have_count(0)
                for path in ('state/', 'trade-close/'):
                    denied = ctx.request.get(self.live_server_url + '/app/api/investments/' + path)
                    self.assertEqual(denied.status, 403)
                    self.assertEqual(denied.json()['error']['code'], 'investments_canary_denied')
                self.assertFalse(errors, errors)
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
            app = loc('vydno-capital')
            expect(app).to_be_visible()
            expect(loc('.investment-demo-label')).to_have_count(0)
            expect(app.locator('.switch')).to_have_text(f'Портфель {actor + 1}')
            text = app.locator('#root').inner_text()
            self.assertNotIn('ДЕМО', text)
            self.assertNotIn('Демонстраційний', text)
            self.assertNotIn('Real ', text)
            # CAPITAL owns the one visible header/navigation. The legacy finance
            # shell must not produce a second header or dock behind it.
            expect(loc('.topbar')).not_to_be_visible()
            expect(loc('.bottom-nav')).not_to_be_visible()
            expect(app.locator('header')).to_be_visible()
            # Reference desktop top is 78px plus its 1px border; mobile is 66px.
            self.assertEqual(app.locator('header').evaluate('e => e.offsetHeight'),
                             79 if width > 800 else 66)
            nav = app.locator('header nav' if width > 800 else 'footer')
            self.assertEqual(nav.locator('button:not(.add)').all_text_contents(),
                             ['Огляд', 'Портфель', 'Операції', 'Податки'])
            expect(nav.locator('[aria-current=page]')).to_have_count(1)
            for svg in nav.locator('svg').all():
                expect(svg).to_be_visible()
                self.assertGreater(svg.bounding_box()['width'], 0)
            self.assertTrue(page.evaluate('document.documentElement.scrollWidth <= innerWidth'))
            capture('dashboard')
            for index in range(6):
                button = app.locator(f'[data-a="range:home:{index}"]')
                button.click()
                expect(button).to_have_attribute('aria-pressed', 'true')
                expect(app.locator('.hero .ranges [aria-pressed=true]')).to_have_count(1)
                if index == 0:
                    expect(app.locator('.hero .chart')).to_contain_text('За цей період немає котирувань')
            app.locator('[data-a="calendar:home"]').click()
            expect(app.locator('.panel')).to_be_visible()
            start_date = app.locator('#start').input_value()
            end_date = app.locator('#end').input_value()
            app.locator('[data-a="dates:home"]').click()
            expect(app.locator('[data-a="calendar:home"]').first).to_have_attribute('aria-pressed', 'true')
            app.locator('[data-a="calendar:home"]').first.click()
            expect(app.locator('#start')).to_have_value(start_date)
            expect(app.locator('#end')).to_have_value(end_date)
            app.locator('[data-a="clearRange:home"]').click()
            expect(app.locator('[data-a="range:home:2"]')).to_have_attribute('aria-pressed', 'true')
            if width == 390:
                # The asynchronous P&L response must not steal a press on the
                # calendar or discard its dates while the user is reopening it.
                calendar = app.locator('.hero .ranges [data-a="calendar:home"]')
                calendar.click()
                pending_pnl = []
                page.route('**/app/api/investments/state/**pnl_from=*',
                           lambda route: pending_pnl.append(route), times=1)
                with page.expect_request(lambda r: 'pnl_from=' in r.url):
                    app.locator('[data-a="dates:home"]').click()
                expect(calendar).to_have_attribute('aria-pressed', 'true')
                self.assertEqual(len(pending_pnl), 1)
                calendar.scroll_into_view_if_needed()
                button = calendar.element_handle()
                box = calendar.bounding_box()
                page.mouse.move(box['x'] + box['width']/2, box['y'] + box['height']/2)
                page.mouse.down()
                try:
                    with page.expect_response(lambda r: 'pnl_from=' in r.url) as pnl_response:
                        pending_pnl.pop().continue_()
                    self.assertEqual(pnl_response.value.status, 200)
                    pnl_response.value.finished()
                    page.evaluate('() => new Promise(done => requestAnimationFrame(() => requestAnimationFrame(() => done(true))))')
                    self.assertTrue(button.evaluate('el => el.isConnected'),
                                    'P&L response replaced the pressed calendar button')
                finally:
                    page.mouse.up()
                expect(app.locator('#start')).to_have_value(start_date)
                expect(app.locator('#end')).to_have_value(end_date)
                app.locator('[data-a="clearRange:home"]').click()
                expect(app.locator('[data-a="range:home:2"]')).to_have_attribute('aria-pressed', 'true')
                # Backgrounding destroys protected contents. A fresh gate alone
                # must not expose cached CAPITAL before its state has returned.
                page.evaluate('''() => {
                    Object.defineProperty(document, 'hidden', {value: true, configurable: true});
                    document.dispatchEvent(new Event('visibilitychange'));
                }''')
                expect(loc('#appModeSwitch')).to_be_hidden()
                expect(loc('#investmentsApp')).to_be_hidden()
                expect(app).to_have_count(0)
                pending = []
                page.route('**/app/api/investments/state/**', lambda route: pending.append(route), times=1)
                page.evaluate('''() => {
                    delete document.hidden;
                    document.dispatchEvent(new Event('visibilitychange'));
                }''')
                expect(loc('#investmentsApp')).to_be_visible()
                expect(loc('[data-app-mode=investments]')).to_have_attribute('aria-pressed', 'true')
                expect(app).to_have_count(0)
                expect(app.locator('[data-a="add"]')).to_have_count(0)
                self.assertEqual(len(pending), 1)
                pending.pop().continue_()
                expect(app).to_be_visible()
                expect(nav.locator('[data-a="page:home"]')).to_have_attribute('aria-current', 'page')
                expect(nav.locator('[data-a="add"]') if width <= 800 else app.locator('header [data-a="add"]')).to_be_enabled()
            for tab in ('wallet', 'add', 'ops', 'tax', 'home', 'wallet'):
                item = (nav.locator('[data-a="add"]') if width <= 800 else app.locator('header [data-a="add"]')) if tab == 'add' else nav.locator(f'[data-a="page:{tab}"]')
                item.click()
                if tab == 'add':
                    expect(loc('#invDialog[open]')).to_be_visible()
                    # Close the actual add UI without previewing or saving.
                    loc('#invDialog').press('Escape')
                    expect(loc('#invDialog')).not_to_be_visible()
                else:
                    expect(item).to_have_attribute('aria-current', 'page')
                    expect(nav.locator('[aria-current=page]')).to_have_count(1)
                    expect(app.locator({'wallet':'#walletSearch', 'ops':'#opSearch',
                                        'tax':'.details h2', 'home':'.hero'}[tab])).to_be_visible()
                capture(tab)
                if tab == 'tax':
                    expect(app.locator('.details')).to_contain_text('Скоро')
                if tab == 'ops':
                    app.locator('[data-a="funding"]').click()
                    expect(app.locator('.panel')).to_be_visible()
                    expect(app.locator('.panel h2')).to_have_text('Рух коштів')
                    expect(item).to_have_attribute('aria-current', 'page')
                    app.locator('[data-a="close"]').click()
                    expect(app.locator('.panel')).to_have_count(0)

            def finance():
                app.locator('[data-a="settings"]').click()
                app.locator('#modal [data-a="finance"]').click()
                expect(loc('.topbar')).to_be_visible()
                expect(app).not_to_be_visible()

            finance()
            expect(loc('[data-screen=overview]')).to_be_visible()
            check_dock(['Огляд', 'Гроші', 'Додати', 'Аналітика', 'Статус'])
            self.assertEqual(geometry(), start)
            loc('[data-target=money].nav-btn').click()
            loc('#modeInvestmentsLink').click()
            expect(nav.locator('[data-a="page:wallet"]')).to_have_attribute('aria-current', 'page')
            finance()
            expect(loc('[data-screen=money]')).to_be_visible()
            self.assertTrue(page.evaluate('window.modeJourney'))
            page.goto(self.live_server_url + '/app/investments/', wait_until='networkidle')
            expect(app).to_be_visible()
            if width == 390:
                page.route('**/app/api/dashboard-entry', lambda route: route.fulfill(json={}))
                page.evaluate("window.dispatchEvent(new PageTransitionEvent('pageshow', {persisted: true}))")
                expect(loc('#appModeSwitch')).to_be_hidden()
                expect(loc('#investmentsApp')).to_be_hidden()
                expect(app).to_have_count(0)
                expect(loc('[data-inv-nav]')).to_have_count(0)
            else:
                finance()
            expect(loc('[data-screen=overview]')).to_be_visible()
            self.assertFalse(errors, errors)
            print('MODE', engine, width, 'PASS: finance 5, CAPITAL 5, single header, periods, return, direct', flush=True)
        except Exception:
            capture('failure')
            print('MODE FAILED', engine, width, 'errors', errors, flush=True)
            raise
        finally:
            ctx.close()
            self.assertFalse(writes, 'Navigation must not send investment write requests')
