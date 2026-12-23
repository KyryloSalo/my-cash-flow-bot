"""Two tracked test owners and an outsider in the normal, same-origin PWA."""
from playwright.sync_api import expect, sync_playwright

from miniapp import acceptance_mode_navigation as modes


class CapitalJourney(modes.CanaryModeBrowserAcceptance):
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
                        page.goto(self.live_server_url + '/app/?source=pwa', wait_until='networkidle')
                        loc = page.locator
                        entry = loc('#modeInvestmentsLink')
                        if index == 2:
                            expect(entry).not_to_be_visible()
                            expect(loc('vydno-capital')).to_have_count(0)
                            for path in ['investments/', 'api/investments/state/', 'api/investments/trade-close/']:
                                response = context.request.get(self.live_server_url + '/app/' + path, max_redirects=0)
                                if path == 'investments/':
                                    self.assertEqual(response.status, 302)
                                    self.assertEqual(response.headers.get('location'), '/app/')
                                else:
                                    self.assertEqual(response.status, 403)
                                    self.assertEqual(response.json()['error']['code'], 'investments_canary_denied')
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
                        self.assertEqual(app.locator('header').evaluate('e=>e.offsetHeight'), 66)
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
                        app.locator('[data-a="settings"]').tap()
                        app.locator('[data-a="finance"]').tap()
                        expect(loc('.topbar')).to_be_visible()
                        expect(loc('.bottom-nav')).to_be_visible()
                        expect(app).not_to_be_visible()
                        self.assertFalse(errors, errors)
                        context.close()
                finally:
                    browser.close()
        self.assertEqual(self.ledger(), before)
