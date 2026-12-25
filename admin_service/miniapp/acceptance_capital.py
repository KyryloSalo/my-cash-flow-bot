"""Two tracked test owners and an outsider in the normal, same-origin PWA."""
from time import monotonic
from urllib.parse import parse_qs, urlsplit

from playwright.sync_api import expect, sync_playwright

from investments.exchange import read_package, read_xlsx
from miniapp import acceptance_mode_navigation as modes


class CapitalJourney(modes.CanaryModeBrowserAcceptance):
    def _open_dashboard(self, page, allowed):
        # Bootstrap decides access. Goals and chart requests can outlive the dashboard.
        deadline = monotonic() + 9

        def remaining():
            return max(1, (deadline - monotonic()) * 1000)

        bootstrap = self.live_server_url + '/app/api/bootstrap'
        with page.expect_response(lambda r: r.url.partition('?')[0] == bootstrap,
                                  timeout=remaining()) as response:
            page.goto(self.live_server_url + '/app/?source=pwa', wait_until='domcontentloaded',
                      timeout=remaining())
        self.assertEqual(response.value.status, 200)
        payload = response.value.json()
        expect(page.locator('#dashboardApp')).to_be_visible(timeout=remaining())
        entry = page.locator('#modeInvestmentsLink')
        if allowed:
            self.assertEqual(payload['investments_entry_url'], '/app/investments/')
            expect(entry).to_have_attribute('href', '/app/investments/', timeout=remaining())
            expect(entry).to_be_visible(timeout=remaining())
        else:
            self.assertNotIn('investments_entry_url', payload)
            expect(page.locator('#appModeSwitch')).to_be_hidden(timeout=remaining())
            expect(page.locator('#modeInvestmentsLink[href]')).to_have_count(0, timeout=remaining())
        self.assertLessEqual(monotonic(), deadline, 'Dashboard access decision exceeded 9000 ms')
        return entry

    def _check_exports(self, page, app, account):
        endpoint = self.live_server_url + '/app/api/investments/export/'

        def download(button, fmt, reader):
            expect(button).to_be_visible()
            expect(button).to_be_enabled()
            with page.expect_download() as file, page.expect_response(
                lambda r: r.url.partition('?')[0] == endpoint
            ) as response:
                button.tap()
            self.assertEqual(response.value.request.method, 'GET')
            self.assertEqual(response.value.status, 200)
            query = parse_qs(urlsplit(response.value.url).query)
            self.assertEqual(query['format'], [fmt])
            path = file.value.path()
            if path is None:
                self.fail('Missing export download')
            package = reader(path.read_bytes())
            self.assertEqual([(a['id'], a['name']) for a in package['accounts']],
                             [(account['id'], account['name'])])
            self.assertEqual(package['events'], [])
            return query

        with page.expect_response(lambda r: '/app/api/investments/state/' in r.url and
                                  parse_qs(urlsplit(r.url).query).get('kind') == ['buy']) as state:
            app.locator('[data-a="optype:buy"]').tap()
        self.assertEqual(state.value.status, 200)
        expect(app.locator('[data-a="optype:buy"].on')).to_be_visible()
        journal = download(app.locator('[data-a="export"]'), 'csv', read_package)
        self.assertEqual(journal['kind'], ['buy'])
        app.locator('[data-a="exportForm"]').tap()
        form = page.locator('#invDialog[open] #invExportForm')
        expect(form.locator('[name=delivery] option')).to_have_count(1)
        expect(form.locator('[name=delivery]')).to_have_value('download')
        form.locator('[name=format]').select_option('xlsx')
        form.locator('[name=account_id]').select_option(str(account['id']))
        workbook = download(form.locator('[type=submit]'), 'xlsx', read_xlsx)
        self.assertEqual(workbook['account_ids'], [str(account['id'])])
        expect(form).not_to_be_visible()

    def test_protected_capital(self):
        cookies = [self.session_cookie(user) for user in self.users]
        before = self.ledger()
        with sync_playwright() as pw:
            for engine in (pw.chromium, pw.webkit):
                browser = engine.launch()
                try:
                    for index, cookie in enumerate(cookies):
                        context = browser.new_context(viewport={'width': 390, 'height': 844},
                            locale='uk-UA', timezone_id='Europe/Kyiv', has_touch=True, service_workers='block')
                        context.add_cookies([cookie])
                        page = context.new_page()
                        page.set_default_timeout(9000)
                        page.route('**/*', lambda route: route.continue_() if
                            route.request.url.startswith(self.live_server_url + '/') else route.abort())
                        errors = []
                        page.on('pageerror', lambda e: errors.append(str(e)))
                        entry = self._open_dashboard(page, allowed=index != 2)
                        loc = page.locator
                        if index == 2:
                            expect(entry).not_to_be_visible()
                            expect(loc('vydno-capital')).to_have_count(0)
                            for path in ['investments/', 'api/investments/state/', 'api/investments/trade-close/',
                                         'api/investments/export/?format=csv', 'api/investments/export/?format=xlsx']:
                                response = context.request.get(self.live_server_url + '/app/' + path, max_redirects=0)
                                if path == 'investments/':
                                    self.assertEqual(response.status, 302)
                                    self.assertEqual(response.headers.get('location'), '/app/')
                                else:
                                    self.assertEqual(response.status, 403)
                                    self.assertEqual(response.json()['error']['code'], 'investments_canary_denied')
                            self.assertFalse(errors, errors)
                            print('CAPITAL', engine.name, 'outsider denied including exports', flush=True)
                            context.close()
                            continue
                        with page.expect_response(lambda r: '/app/api/investments/state/' in r.url) as state:
                            entry.click()
                        accounts = state.value.json()['accounts']
                        self.assertEqual(len(accounts), 1)
                        self.assertEqual(accounts[0]['name'], f'ДЕМО · Портфель {index + 1}')
                        app = loc('vydno-capital')
                        expect(app.locator('.hero .ranges button')).to_have_count(7)
                        expect(app.locator('header')).to_be_visible()
                        expect(app.locator('footer .add')).to_be_visible()
                        expect(loc('.bottom-nav')).not_to_be_visible()
                        expect(loc('.topbar')).not_to_be_visible()
                        expect(app.locator('.switch')).to_have_text(f'Портфель {index + 1}')
                        self.assertTrue(page.evaluate('() => !!window.CapitalChart?.mount'))
                        self.assertTrue(page.evaluate('() => [...document.styleSheets].some(s=>s.href?.includes("investment-entry.css"))'))
                        self.assertEqual(app.locator('header .top').evaluate('e=>e.offsetHeight'), 66)
                        expect(app.locator('header .brand-title')).to_have_text('vydno.capital')
                        expect(app.locator('header .capital-modes [aria-pressed=true]')).to_be_visible()
                        expect(app.locator('header [data-a=finance]')).to_be_visible()
                        app.locator('footer .add').tap()
                        close = loc('#invDialog[open] #invClose')
                        expect(close).to_be_visible()
                        expect(close).to_have_accessible_name('Закрити')
                        self.assertTrue(close.evaluate('''b => {
                            const box=b.getBoundingClientRect();
                            return !!b.querySelector('svg') && box.right <= innerWidth &&
                                box.left >= 0 && b.scrollWidth <= b.clientWidth &&
                                b.contains(document.elementFromPoint(box.x+box.width/2, box.y+box.height/2));
                        }'''), 'Close icon must fit its hit target')
                        close.tap()
                        expect(loc('#invDialog')).not_to_be_visible()
                        app.locator('[data-a="pick"]:visible').first.tap()
                        app.locator('[data-a="create"]').tap()
                        expect(loc('#invDialogTitle')).to_have_text('Новий портфель')
                        form = loc('#invCommandForm')
                        balance = form.locator('[name=opening_balance]')
                        expect(balance).to_be_visible()
                        self.assertTrue(loc('#invDialog').evaluate('''node => {
                            const r = node.getBoundingClientRect();
                            return r.top > 0 && Math.abs(innerHeight - r.bottom) <= 1;
                        }'''), 'Portfolio creation should use the compact bottom sheet')
                        expect(form.locator('[name=cash_mode]')).not_to_be_visible()
                        form.locator('summary').first.press('Enter')
                        expect(form.locator('[name=cash_mode]')).to_be_visible()
                        form.locator('[name=name]').fill('Тестовий портфель')
                        balance.fill('123,45')
                        with page.expect_response(lambda r: '/investments/prepare/' in r.url) as preview:
                            form.locator('[type=submit]').click()
                        self.assertEqual(preview.value.status, 200)
                        command = preview.value.request.post_data_json
                        if not isinstance(command, dict):
                            self.fail('Expected account preview payload')
                        opening = command['data']['opening_cash']
                        self.assertEqual(len(opening), 1)
                        self.assertEqual(opening[0]['amount'], '123.45')
                        self.assertEqual(opening[0]['currency'], 'USD')
                        expect(loc('#invDialogBody')).to_contain_text('123,45')
                        loc('#invBack').click()
                        expect(balance).to_have_value('123,45')
                        page.once('dialog', lambda dialog: dialog.accept())
                        close.tap()
                        app.locator('[data-a="section:1"]').tap()
                        expect(app.locator('.holdings [data-a="alloc"]')).to_be_visible()
                        app.locator('footer [data-a="page:ops"]').tap()
                        expect(app.locator('#opSearch')).to_be_visible()
                        app.locator('[data-a="calendar:ops"]').tap()
                        expect(app.locator('.panel')).to_be_visible()
                        app.locator('[data-a="close"]').tap()
                        self._check_exports(page, app, accounts[0])
                        print('CAPITAL', engine.name, index, 'owner-only CSV and XLSX downloaded', flush=True)
                        app.locator('[data-a="settings"]').tap()
                        app.locator('#modal [data-a="finance"]').tap()
                        expect(loc('.topbar')).to_be_visible()
                        expect(app).not_to_be_visible()
                        with page.expect_response(lambda r: '/app/api/investments/state/' in r.url) as reopened:
                            entry.click()
                        self.assertEqual(reopened.value.status, 200)
                        logo = app.locator('header .brand img')
                        expect(logo).to_be_visible()
                        expect(logo).to_have_css('object-fit', 'contain')
                        logo.evaluate('img => img.decode()')
                        metrics = logo.evaluate('''img => {
                            const box = img.getBoundingClientRect();
                            return [img.currentSrc === document.querySelector('.topbar .brand img').currentSrc,
                                    img.naturalWidth, box.width, box.height];
                        }''')
                        self.assertTrue(metrics[0], metrics)
                        self.assertGreater(metrics[1], 0)
                        self.assertGreaterEqual(metrics[2], 24)
                        self.assertEqual(metrics[2], metrics[3])
                        app.locator('header [data-a="finance"]').tap()
                        expect(loc('#dashboardApp')).to_be_visible()
                        expect(entry).to_be_visible()
                        expect(loc('.topbar')).to_be_visible()
                        expect(loc('.bottom-nav')).to_be_visible()
                        expect(app).not_to_be_visible()
                        self.assertFalse(errors, errors)
                        context.close()
                finally:
                    browser.close()
        self.assertEqual(self.ledger(), before)
        print('CAPITAL ledger unchanged', flush=True)
