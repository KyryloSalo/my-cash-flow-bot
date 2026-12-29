"""Run explicitly with the isolated PostgreSQL PWA test runner."""
import os
from datetime import timedelta
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from django.test import override_settings
from django.utils import timezone
from playwright.sync_api import sync_playwright, expect

from investments.models import InvestmentAccount, InvestmentScope
from miniapp import acceptance_asset_purchase as purchase
from miniapp import acceptance_mode_navigation as modes
from subscriptions.models import Subscription


@override_settings(INVESTMENTS_REAL_ENABLED=True, INVESTMENTS_CANARY_ENABLED=False)
class RealPurchaseRange(purchase.AssetPurchaseAcceptance):
    demo_portfolio = False


@override_settings(INVESTMENTS_REAL_ENABLED=True, INVESTMENTS_CANARY_ENABLED=False)
class RealPortfolioBrowser(modes.CanaryModeBrowserAcceptance):
    host = '127.0.0.1'
    fixture_user_ids = (90201, 90202, 90203, 90204)
    test_mode_navigation = None
    test_year_response_during_navigation_press = None
    test_authenticated_intraday_chart_uses_server_response_not_daily_carried_points = None

    def test_ordinary_users_and_session_change(self):
        # One existing portfolio and one user who never had a real investment.
        for user, title in ((self.users[0], 'Мої інвестиції'), (self.users[3], 'Портфель ETF')):
            InvestmentAccount.objects.filter(scope__owner_user_id=user.pk, scope__is_demo=False).update(name=title)
        old_cookie = self.session_cookie(self.users[0])
        now = timezone.now()
        Subscription.objects.filter(user=self.users[3]).update(
            expires_at=now - timedelta(hours=1), grace_expires_at=now + timedelta(days=1),
        )
        read_cookie = self.session_cookie(self.users[3])
        for engine, new in zip(('chromium', 'webkit'), self.users[1:3]):
            with self.subTest(browser=engine):
                InvestmentScope.objects.filter(owner_user_id=new.pk, is_demo=False).delete()
                new_cookie = self.session_cookie(new)
                name = 'Мій перший портфель'
                with sync_playwright() as pw:
                    browser = getattr(pw, engine).launch(headless=True)
                    try:
                        self.check_clients(browser, old_cookie, new_cookie, read_cookie, name)
                    finally:
                        browser.close()
                accounts = InvestmentAccount.objects.filter(name=name, scope__owner_user_id=new.pk)
                self.assertFalse(InvestmentAccount.objects.filter(name=name, scope__is_demo=True).exists())
                self.assertEqual(list(accounts.values_list('scope__is_demo', 'scope__owner_user_id')),
                                 [(False, new.pk)])
                print('REAL PORTFOLIO PASS', engine, 'default, resume, switching, session change, preview, commit, first action, XLSX, billing, family, read-only', flush=True)

    def check_clients(self, browser, old_cookie, new_cookie, read_cookie, name):
        def capture(stage):
            folder = os.environ.get('VYDNO_NAV_CAPTURES')
            if folder:
                path = Path(folder) / f'{browser.browser_type.name}-390-{stage}.png'
                path.parent.mkdir(parents=True, exist_ok=True)
                page.screenshot(path=str(path), animations='disabled')

        context = browser.new_context(viewport={'width': 390, 'height': 844}, has_touch=True,
                                      service_workers='block', reduced_motion='reduce')
        context.add_cookies([old_cookie])
        page = context.new_page()
        page.set_default_timeout(18000)
        errors = []
        page.on('pageerror', lambda err: errors.append(str(err)))
        page.route('**/*', lambda route: route.continue_() if
                   route.request.url.startswith(self.live_server_url + '/') else route.abort())
        app = page.locator('vydno-capital')
        page.add_init_script("""window.shownScreens = [];
          new MutationObserver(() => {
            const current = document.querySelector('#dashboardApp:not([hidden]) .screen.is-active');
            if (current && current.dataset.screen !== window.shownScreens.at(-1))
              window.shownScreens.push(current.dataset.screen);
          }).observe(document, {childList:true, attributes:true, subtree:true});
        """)
        with page.expect_response(lambda r: '/app/api/investments/state/' in r.url) as state:
            page.goto(self.live_server_url + '/app/?source=pwa', wait_until='networkidle', timeout=35000)
        self.assertEqual(page.evaluate('window.shownScreens'), ['investments'])
        self.assertEqual(state.value.status, 200)
        self.assertEqual([a['name'] for a in state.value.json()['accounts']], ['Мої інвестиції'])
        expect(app.locator('.switch')).to_have_text('Мої інвестиції', timeout=12000)
        capture('existing')
        app.locator('[data-a="finance"]:visible').first.tap()
        expect(page.locator('.screen[data-screen="overview"]')).to_be_visible()
        self.resume_tab(page)
        expect(page.locator('.screen[data-screen="overview"]')).to_be_visible()
        page.locator('#modeInvestmentsLink').tap()
        expect(app.locator('.switch')).to_have_text('Мої інвестиції')
        self.resume_tab(page)
        expect(app.locator('.switch')).to_be_visible()
        app.locator('footer .add').tap()
        expect(page.locator('#invDialog[open]')).to_be_visible()
        context.add_cookies([new_cookie])
        # Simulate a browser restoring its cached tab after a different login.
        with page.expect_response(lambda r: '/app/api/investments/state/' in r.url) as state:
            with page.expect_navigation(wait_until='networkidle', timeout=35000):
                page.evaluate("window.dispatchEvent(new PageTransitionEvent('pageshow', {persisted:true}))")
        expect(page.locator('#invDialog[open]')).to_have_count(0)
        self.assertEqual(page.evaluate('window.shownScreens'), ['investments'])
        self.assertEqual(state.value.status, 200)
        self.assertEqual(state.value.json()['accounts'], [])
        expect(app.locator('footer .add')).to_be_visible(timeout=12000)
        capture('empty')
        expect(app.get_by_text('Додати перший актив', exact=True)).to_be_visible()
        use_import = browser.browser_type.name == 'webkit'
        choices = [('Імпортувати операції', 'для імпорту'), ('Додати перший актив', 'перший актив')]
        if use_import:
            choices.reverse()
        form = page.locator('#invCommandForm')
        for index, (label, hint) in enumerate(choices):
            app.get_by_text(label, exact=True).tap()
            expect(form).to_contain_text(hint)
            if not index:
                page.locator('#invClose').click()
        form.locator('[name=name]').fill(name)
        self.resume_tab(page)
        expect(form.locator('[name=name]')).to_have_value(name)
        page.route('**/app/api/dashboard-entry*', lambda route: route.fulfill(
            status=503, json={'error': {'code': 'temporary'}}), times=1)
        page.evaluate("window.dispatchEvent(new PageTransitionEvent('pageshow', {persisted:true}))")
        expect(page.locator('#portfolioReconnect')).to_be_visible()
        page.locator('#retryPortfolioAccess').click()
        expect(page.locator('#portfolioReconnect')).to_be_hidden()
        expect(form.locator('[name=name]')).to_have_value(name)
        form.locator('[name=opening_balance]').fill('123,45')
        page.once('dialog', lambda prompt: prompt.dismiss())
        page.keyboard.press('Escape')
        expect(form.locator('[name=opening_balance]')).to_have_value('123,45')
        expect(form).to_be_visible()
        with page.expect_response(lambda r: '/investments/prepare/' in r.url) as preview:
            form.locator('[type=submit]').click()
        self.assertEqual(preview.value.status, 200)
        expect(page.locator('#invDialogBody')).to_contain_text('123,45')
        token = page.locator('[data-portfolio-context]').get_attribute('data-portfolio-context')
        current = context.request.get(self.live_server_url + '/app/api/investments/state/',
                                      headers={'X-Vydno-Portfolio': token})
        self.assertEqual(current.status, 200)
        self.assertEqual(current.json()['accounts'], [])
        capture('preview')
        with page.expect_response(lambda r: '/investments/commit/' in r.url) as committed:
            page.locator('#invConfirm').click()
        self.assertEqual(committed.value.status, 200)
        expect(app.locator('.switch')).to_have_text(name, timeout=12000)
        expect(page.locator('#invImportForm' if use_import else '#invAddAssetSearch')).to_be_visible()
        capture('import' if use_import else 'picker')
        page.locator('#invClose').click()
        capture('created')
        self.check_journal_export(page, app)
        with page.expect_response(lambda r: '/app/api/bootstrap' in r.url, timeout=12000) as latest:
            app.locator('[data-a="finance"]:visible').first.tap()
        self.assertEqual(latest.value.status, 200)
        expect(page.locator('.screen[data-screen="overview"]')).to_be_visible()
        page.goto(self.live_server_url + '/app/?screen=settings&section=billing',
                  wait_until='networkidle', timeout=35000)
        expect(page.locator('.screen[data-screen="settings"]')).to_be_visible()
        self.assertNotIn('investments', page.evaluate('window.shownScreens'))
        self.resume_tab(page)
        expect(page.locator('.screen[data-screen="settings"]')).to_be_visible()
        capture('billing')
        page.route('**/app/api/dashboard-entry*', lambda route: route.fulfill(
            status=403, json={'error': {'code': 'access_blocked'}}), times=1)
        with page.expect_navigation(wait_until='networkidle', timeout=15000):
            page.evaluate("window.dispatchEvent(new PageTransitionEvent('pageshow', {persisted:true}))")
        expect(page.locator('.screen[data-screen="settings"]')).to_be_visible()
        page.goto(self.live_server_url + '/app/family/join/test-invite/',
                  wait_until='networkidle', timeout=35000)
        expect(page.locator('[data-money-panel="family"]')).to_be_visible()
        self.assertNotIn('investments', page.evaluate('window.shownScreens'))
        context.add_cookies([read_cookie])
        page.goto(self.live_server_url + '/app/investments/', wait_until='networkidle', timeout=35000)
        expect(app.locator('.switch')).to_have_text('Портфель ETF', timeout=12000)
        if page.locator('#cardBindingModal').is_visible():
            page.locator('#cardBindingLater').click()
            expect(page.locator('#cardBindingModal')).to_be_hidden()
        expect(app.locator('.notice')).to_contain_text('Доступ лише для перегляду')
        expect(app.locator('[data-a="add"]')).to_have_count(0)
        capture('grace')
        app.locator('[data-a="pick"]:visible').first.tap()
        expect(app.locator('[data-a="create"]')).to_have_count(0)
        self.assertFalse(errors, errors)
        context.close()

    def resume_tab(self, page):
        with page.expect_response(lambda r: '/app/api/dashboard-entry' in r.url) as response:
            page.evaluate("""() => {
              Object.defineProperty(document, 'hidden', {value:true,configurable:true});
              document.dispatchEvent(new Event('visibilitychange'));
              delete document.hidden;
              document.dispatchEvent(new Event('visibilitychange'));
            }""")
        self.assertEqual(response.value.status, 200)
        expect(page.locator('#dashboardApp')).not_to_have_attribute('inert', '')

    def check_journal_export(self, page, app):
        app.locator('[data-a="pick"]:visible').first.tap()
        account = app.locator('[data-a^="select:"]').filter(has_text='Мій перший портфель')
        account_id = account.get_attribute('data-a').split(':')[1]
        with page.expect_response(lambda r: '/investments/state/' in r.url):
            account.tap()
        app.locator('footer [data-a="page:ops"]').tap()
        with page.expect_response(lambda r: '/investments/state/' in r.url and 'kind=buy' in r.url):
            app.locator('[data-a="optype:buy"]').tap()
        with page.expect_response(lambda r: '/investments/state/' in r.url and 'search=EXM' in r.url):
            app.locator('#opSearch').fill('EXM')
        app.locator('[data-a="exportForm"]').tap()
        form = page.locator('#invExportForm')
        expect(form.locator('[name="account_id"]')).to_have_value(account_id)
        expect(form.locator('[name="apply_journal"]')).to_be_checked()
        form.locator('[name="format"]').select_option('xlsx')
        with page.expect_response(lambda r: '/investments/export/' in r.url) as exported:
            form.locator('[type="submit"]').click()
        self.assertEqual(exported.value.status, 200)
        params = parse_qs(urlsplit(exported.value.url).query)
        self.assertEqual(params['account_ids'], [account_id])
        self.assertEqual(params['kind'], ['buy'])
        self.assertEqual(params['search'], ['EXM'])
        self.assertEqual(params['format'], ['xlsx'])
        expect(form).not_to_be_visible()


@override_settings(INVESTMENTS_REAL_ENABLED=True, INVESTMENTS_CANARY_ENABLED=False)
class SetupBrowser(modes.CanaryModeBrowserAcceptance):
    host = '127.0.0.1'
    fixture_user_ids = ()
    test_mode_navigation = None
    test_year_response_during_navigation_press = None
    test_authenticated_intraday_chart_uses_server_response_not_daily_carried_points = None

    def test_two_screen_setup_and_resume(self):
        from categories.models import CategoryTemplate

        now = timezone.now()
        for kind in ("income", "expense"):
            CategoryTemplate.objects.get_or_create(
                type=kind, slug=kind, defaults=dict(name=kind.title(), aliases=[], sort_order=1,
                                                    is_active=True, created_at=now, updated_at=now))
        for index, engine in enumerate(("chromium", "webkit")):
            user = modes.TelegramUser.objects.create(tg_user_id=93420 + index, lang="uk", base_currency="UAH",
                                                    onboarding_completed=False, onboarding_version=0)
            modes.UserAdminState.objects.update_or_create(telegram_user=user, defaults={
                "status": modes.UserAdminState.Status.ACTIVE,
                "subscription_status": modes.UserAdminState.SubscriptionStatus.PAID,
                "access_scope": modes.UserAdminState.AccessScope.PERSONAL_FULL,
                "access_source": "test", "is_blocked": False,
            })
            Subscription.objects.create(user=user, status="active", source="system",
                                        started_at=now, expires_at=now + timedelta(days=7))
            cookie = self.session_cookie(user)
            with sync_playwright() as pw:
                browser = getattr(pw, engine).launch(headless=True)
                try:
                    self.setup_client(browser, cookie, user, engine)
                finally:
                    browser.close()

    def setup_client(self, browser, cookie, user, engine):
        context = browser.new_context(viewport={"width": 390, "height": 844}, has_touch=True,
                                      reduced_motion="reduce", service_workers="block")
        context.add_cookies([cookie])
        page = context.new_page()
        page.route("**/*", lambda r: r.continue_() if r.request.url.startswith(self.live_server_url)
                   else r.abort())
        page.set_default_timeout(15000)
        errors = []
        page.on("pageerror", lambda error: errors.append(str(error)))
        page.goto(self.live_server_url + "/app/?source=pwa", wait_until="networkidle")
        shell = page.locator("#onboardingContent")
        expect(shell).to_contain_text("1/2")
        expect(page.locator("#onboardingBaseCurrency")).to_have_value("UAH")
        expect(page.locator("#onboardingStartDate")).to_have_value(timezone.localdate().isoformat())
        expect(page.locator('[data-onboarding-field="starting_balance"]')).to_have_value("0")
        for width in (320, 430, 1280, 390):
            page.set_viewport_size({"width": width, "height": 844})
            self.assertTrue(page.locator("#onboardingShell").evaluate("el => el.scrollWidth <= el.clientWidth + 1"))
            folder = os.environ.get("VYDNO_NAV_CAPTURES")
            if folder:
                page.screenshot(path=str(Path(folder) / f"{engine}-{width}-onboarding.png"))
        page.locator('[data-onboarding-field="label"]').fill("Моя картка")
        page.locator("#onboardingBaseCurrency").select_option("USD")
        page.locator('[data-onboarding-lang="en"]').tap()
        expect(page.locator('[data-onboarding-field="label"]')).to_have_value("Моя картка")
        page.locator('[data-onboarding-lang="uk"]').tap()
        page.locator("[data-onboarding-review]").tap()
        expect(shell).to_contain_text("2/2")
        expect(shell).to_contain_text("USD")
        expect(shell).to_contain_text("Моя картка")
        if folder:
            page.screenshot(path=str(Path(folder) / f"{engine}-390-review.png"))
        page.reload(wait_until="networkidle")
        expect(shell).to_contain_text("2/2")
        page.locator("[data-onboarding-back]").tap()
        expect(page.locator('[data-onboarding-field="label"]')).to_have_value("Моя картка")
        page.locator("[data-onboarding-review]").tap()
        expect(shell).to_contain_text("2/2")
        def account_count():
            return modes.Account.objects.filter(tg_user=user).count()
        # The live server handles all mutations. Only inspect the DB outside
        # Playwright's event loop via a short-lived thread.
        from concurrent.futures import ThreadPoolExecutor
        from django.db import connections
        def inspect_setup():
            try:
                return account_count(), set(modes.Category.objects.filter(tg_user=user).values_list("type", flat=True))
            finally:
                connections.close_all()
        with ThreadPoolExecutor(max_workers=1) as executor:
            self.assertEqual(executor.submit(inspect_setup).result(), (0, set()))
            with page.expect_response(lambda r: "/app/api/settings" in r.url) as settings:
                with page.expect_response(lambda r: "/onboarding/confirm" in r.url) as confirmed:
                    page.locator("[data-onboarding-confirm]").tap()
            self.assertEqual(confirmed.value.status, 200)
            self.assertEqual(settings.value.status, 200)
            self.assertIn("199", settings.value.json()["access"]["monthly_price_label"])
            expect(page.locator("#onboardingShell")).to_be_hidden()
            expect(page.locator("#investmentsApp")).to_be_visible()
            page.wait_for_load_state("networkidle")
            self.assertEqual(executor.submit(inspect_setup).result(), (1, {"income", "expense"}))
            page.reload(wait_until="networkidle")
            expect(page.locator("#onboardingShell")).to_be_hidden()
            expect(page.locator("#investmentsApp")).to_be_visible()
            self.assertEqual(executor.submit(inspect_setup).result()[0], 1)
        self.assertFalse(errors, errors)
        context.close()
        print("TWO SCREEN SETUP PASS", engine, flush=True)
