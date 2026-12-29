"""Authenticated CAPITAL purchase range against a synthetic portfolio and local prices."""
import hashlib
from datetime import timedelta
from decimal import Decimal
from unittest.mock import patch

from django.db import connection
from django.utils import timezone
from playwright.sync_api import expect, sync_playwright

from investments import services, state_cache
from investments.models import InvestmentAccount, InvestmentEvent, InvestmentScope, Instrument, PriceSnapshot
from miniapp import acceptance_mode_navigation as nav


class AssetPurchaseAcceptance(nav.CanaryModeBrowserAcceptance):
    demo_portfolio = True
    host = '127.0.0.1'
    test_mode_navigation = None
    test_year_response_during_navigation_press = None
    test_authenticated_intraday_chart_uses_server_response_not_daily_carried_points = None

    def day(self, age):
        return self.end - timedelta(days=age)

    def test_primary_purchase_range(self):
        self.assertTrue(connection.settings_dict['NAME'].startswith('test_'))
        self.assertEqual(connection.settings_dict['HOST'], self.host)
        owner = self.users[0]
        scope = InvestmentScope.objects.get(owner_user_id=owner.pk, is_demo=self.demo_portfolio)
        self.end = timezone.localdate()
        self.main = InvestmentAccount.objects.get(scope=scope)
        self.other, self.opening = [
            InvestmentAccount.objects.create(scope=scope, owner_user_id=owner.pk,
                cash_mode='incomplete', name=name, broker='DEMO USD')
            for name in ('Second', 'Opening')
        ]
        self.item = Instrument.objects.create(scope=scope, owner_user_id=owner.pk,
            name='TEST USD', asset_type='stock')
        for account, kind, age, qty, price in (
            (self.other, 'buy', 56, '1', '100'),
            (self.main, 'buy', 42, '3', '101'),
            (self.opening, 'opening_position', 21, '1', None),
            (self.main, 'buy', 6, '2', '106'),
            (self.main, 'sell', 3, '1', '107'),
        ):
            day = self.day(age)
            payload = dict(instrument_id=str(self.item.pk), currency='USD', quantity=qty, fees=[])
            if kind == 'opening_position':
                payload.update(acquired_date=day.isoformat(), cost_known=False, rate_snapshots=[])
            else:
                payload.update(price=price, rate_snapshots=[dict(
                    currency='USD', requested_date=day.isoformat(), effective_date=day.isoformat(),
                    value='40', source='synthetic-range', override=False,
                    raw_hash=hashlib.sha256(str(age).encode()).hexdigest())])
            InvestmentEvent.objects.create(scope=scope, account=account, owner_user_id=owner.pk,
                kind=kind, trade_date=day, payload=payload)
        PriceSnapshot.objects.create(scope=scope, instrument=self.item, owner_user_id=owner.pk,
            currency='USD', price=Decimal('110'), price_date=self.end, source='synthetic-range')
        original = services.market_valuations

        def quotes(projection):
            result = original(projection)
            result['asset_price_histories'] = {f'{self.item.pk}|USD': dict(ticker='TEST',
                currency='USD', provider='synthetic', points=points, max_gap_days=4, status='available')}
            return result

        cookie = self.session_cookie(owner)
        before = self.ledger()
        with patch.object(services, 'market_valuations', side_effect=quotes), sync_playwright() as pw:
            for engine, width, gaps in ((pw.chromium, 390, False), (pw.webkit, 320, True),
                                        (pw.chromium, 360, True), (pw.webkit, 375, False)):
                with self.subTest(engine=engine.name, width=width, gaps=gaps):
                    # A first purchase can fall before the first close. The live price can be newer.
                    omitted = {56, 42, 1, 0} if gaps else set()
                    points = [dict(date=self.day(age).isoformat(), price=str(110 - Decimal(age) / 5))
                              for age in range(64, -1, -1) if age not in omitted]
                    browser = engine.launch(headless=True)
                    try:
                        ctx = browser.new_context(viewport={'width': width, 'height': 844},
                            is_mobile=True, has_touch=True, service_workers='block', reduced_motion='reduce')
                        ctx.add_cookies([cookie])
                        # Each provider fixture gets its own real cache for this same portfolio revision.
                        with patch.object(state_cache, 'warm_cache', state_cache.WarmStateCache()):
                            self.check_range(ctx.new_page(), gaps)
                        print('PURCHASE RANGE PASS', engine.name, width, 'gaps', gaps, flush=True)
                    finally:
                        browser.close()
        self.assertEqual(self.ledger(), before)

    def check_range(self, page, gaps):
        errors, writes = [], []
        page.set_default_timeout(15000)
        page.on('pageerror', lambda err: errors.append(err.name))
        page.on('request', lambda req: writes.append(req.method) if '/app/api/investments/' in req.url
                and req.method not in ('GET', 'HEAD', 'OPTIONS') else None)
        page.route('**/*', lambda route: route.continue_() if route.request.url.startswith(
            self.live_server_url + '/') else route.abort())
        with page.expect_response(lambda r: '/app/api/investments/state/' in r.url) as response:
            page.goto(self.live_server_url + '/app/?source=pwa', wait_until='networkidle', timeout=30000)
            if self.demo_portfolio:
                page.locator('#modeInvestmentsLink').click()
        self.assertEqual(response.value.status, 200)
        state = response.value.json()
        self.assertEqual(len(state['positions']), 3)
        quotes = state['asset_price_histories'][f'{self.item.pk}|USD']['points']
        self.assertEqual(quotes[-1]['date'], self.day(2 if gaps else 0).isoformat())
        app = page.locator('vydno-capital')
        expect(app.locator('.hero .ranges')).to_be_visible()
        expect(app.locator('.hero [data-a="purchase"]')).to_have_count(0)
        panel = app.locator('#modal')
        purchase = panel.locator('.ranges [data-a="purchase"]')
        calendar = panel.locator('.ranges [data-a="calendar:asset"]')
        dates = panel.locator('.purchase-dates')
        graph = panel.locator('.chart svg[aria-label]')

        def open_asset(account):
            # Closing a sheet pops its history entry asynchronously.
            page.wait_for_function("() => !window.history.state?.capitalPanel")
            key = f'{account.pk}|{self.item.pk}|USD'
            app.locator(f'.holdings .asset[data-a="asset:{key}"]').click()
            expect(panel.locator('.ranges')).to_be_visible()

        def check_selected(age, records):
            start = self.day(age)
            expect(purchase).to_have_attribute('aria-pressed', 'true')
            expect(calendar).to_have_attribute('aria-pressed', 'false')
            expect(dates).to_have_text(f'{start:%d.%m.%Y} — {self.end:%d.%m.%Y}')
            expect(panel.locator('[data-a^="focusop:"]')).to_have_count(records)
            expect(panel.locator('.chart .trade-list button')).to_have_count(records)
            label = graph.get_attribute('aria-label')
            first = self.day(age - 1) if gaps else start
            last = self.day(2) if gaps else self.end
            self.assertTrue(label.startswith(f'Історія: {first.isoformat()} '), label)
            self.assertIn(last.isoformat(), label)
            expect(panel.locator('.number')).to_have_text('$110,00')
            if gaps:
                expect(panel.locator('.delta .muted')).to_have_text(f'зміна ціни за {first:%d.%m.%Y} — {last:%d.%m.%Y}')
                expect(panel.locator('.trade-list button[aria-label*="Без котирування"]')).to_have_count(1)
            if age == 42:
                expect(panel.locator('.delta .amount')).to_have_text('+$7,80' if gaps else '+$8,40')
            self.assertTrue(purchase.evaluate("""b => {
                const r=b.getBoundingClientRect(), p=b.closest('.panelbody');
                return r.left>=-1 && r.right<=innerWidth+1 && b.scrollWidth<=b.clientWidth+1 &&
                    b.scrollHeight<=b.clientHeight+1 && p.scrollWidth<=p.clientWidth+1;
            }"""))

        open_asset(self.main)
        expect(purchase).to_have_accessible_name('З моменту купівлі')
        expect(purchase).to_be_in_viewport(ratio=1)
        purchase.tap()
        check_selected(42, 3)
        for index in range(6):
            preset = panel.locator(f'[data-a="range:asset:{index}"]')
            preset.tap()
            expect(preset).to_have_attribute('aria-pressed', 'true')
            expect(purchase).to_have_attribute('aria-pressed', 'false')
            expect(dates).not_to_be_visible()
        self.assertIn(self.day(64).isoformat(), graph.get_attribute('aria-label'))
        calendar.tap()
        panel.locator('#start').fill(self.day(9).isoformat())
        panel.locator('#end').fill(self.day(1).isoformat())
        panel.locator('[data-a="dates:asset"]').tap()
        expect(calendar).to_have_attribute('aria-pressed', 'true')
        expect(purchase).to_have_attribute('aria-pressed', 'false')
        expect(dates).not_to_be_visible()
        purchase.tap()
        check_selected(42, 3)
        panel.locator('[data-a="close"]').click()
        open_asset(self.other)
        expect(purchase).to_have_attribute('aria-pressed', 'false')
        purchase.tap()
        check_selected(56, 1)
        panel.locator('[data-a="close"]').click()
        open_asset(self.opening)
        expect(purchase).to_have_count(0)
        panel.locator('[data-a="close"]').click()
        open_asset(self.main)
        check_selected(42, 3)
        panel.locator('[data-a^="detail:"]').click()
        chart = page.locator('#assetPriceHistory')
        button = chart.locator('[data-asset-period="purchase"]')
        button.click()
        expect(button).to_have_attribute('aria-pressed', 'true')
        expect(chart.locator('svg .history-axis text[y="180"]')).to_have_text(
            [d.strftime('%d.%m.%y') for d in (self.day(42), self.end)])
        expect(chart.locator('#assetHistorySamples')).to_contain_text('40' if gaps else '43')
        self.assertEqual(errors, [])
        self.assertEqual(writes, [])
