"""Opt-in PostgreSQL/Chromium acceptance for mobile investment visuals.

All users, trades, prices and history are synthetic in Django's disposable test DB.
Never import this module from a production entry point or call a market provider.
"""
from __future__ import annotations

import hashlib
import os
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlsplit
from unittest.mock import patch

from django.utils import timezone
from playwright.sync_api import sync_playwright, expect

from accounts.models import Account
from investments import services
from investments.models import Instrument, InvestmentAccount, InvestmentEvent, InvestmentScope, PriceSnapshot
from miniapp.acceptance_mode_navigation import CanaryModeBrowserAcceptance


# The real vendored chart loads when switching from Finance to Investments.
# Observe its public API without replacing, stubbing or altering the renderer.
INSTRUMENT_CHART = """() => {
  window.visualCharts=[];
  const wrap=lib=>({...lib,createChart:(...args)=>{
    const chart=lib.createChart(...args),entry={chart,series:[],lastRuns:new Map()};
    visualCharts.push(entry);
    const add=chart.addSeries.bind(chart);
    chart.addSeries=(...opts)=>{
      const series=add(...opts),set=series.setData.bind(series);
      series.setData=rows=>{entry.lastRuns.set(series,rows.map(point=>({...point})));return set(rows)};
      entry.series.push(series);return series;
    };
    return chart;
  }});
  let current=window.LightweightCharts;
  Object.defineProperty(window,'LightweightCharts',{
    configurable:true,get(){return current},set(value){current=wrap(value)}
  });
  if (current) current=wrap(current);
}"""

BASELINE_BLOBS = {
    'portfolio-area.js': '1d0515bd2d3063e761fd1524f71eeb287813b1ba',
    'vydno-mobile.js': '60cc2e778456b230e8e61ea2d980228ffbfcce06',
    'vydno-folio.css': '7714d3301ef8395b5af29ae86e115e7647fc2daa',
}


class PopulatedMobileVisuals(CanaryModeBrowserAcceptance):
    def test_visuals_in_authenticated_pwa_with_ten_positions(self):
        start = timezone.localdate() - timedelta(days=120)
        symbols = ('SPY', 'ETH-USD', 'NVDA', 'AAPL', 'MSFT', 'VTI', 'GOOGL', 'AMZN', 'META', 'TSLA')
        for actor in (0, 1):
            owner = self.users[actor]
            scope = InvestmentScope.objects.get(owner_user_id=owner.pk, is_demo=True)
            account = InvestmentAccount.objects.get(scope=scope)
            account.cash_mode = 'complete'
            account.opening_cash = [{'date': start.isoformat(), 'currency': 'USD', 'amount': '100000'}]
            account.save(update_fields=['cash_mode', 'opening_cash'])
            for index, symbol in enumerate(symbols):
                trade_day = start + timedelta(days=7 + index * 4)
                instrument = Instrument.objects.create(scope=scope, owner_user_id=owner.pk,
                    name=symbol, asset_type='crypto' if symbol == 'ETH-USD' else 'stock')
                rate = {'currency': 'USD', 'requested_date': trade_day.isoformat(),
                    'effective_date': trade_day.isoformat(), 'value': '40',
                    'source': 'synthetic-mobile-visual-test', 'override': False,
                    'raw_hash': hashlib.sha256(f'{actor}-{index}-{trade_day}'.encode()).hexdigest()}
                InvestmentEvent.objects.create(scope=scope, account=account, owner_user_id=owner.pk,
                    kind='buy', trade_date=trade_day,
                    payload={'instrument_id': str(instrument.pk), 'currency': 'USD',
                             'quantity': '1', 'price': '10000', 'fees': [], 'rate_snapshots': [rate]})
                PriceSnapshot.objects.create(scope=scope, instrument=instrument, owner_user_id=owner.pk,
                    currency='USD', price=Decimal('11900'), price_date=timezone.localdate(),
                    source='synthetic-mobile-visual-test')

        sessions = [self.session_cookie(user) for user in self.users]
        def financial_snapshot():
            # Capture complete persisted rows, not just counts and mutable payloads.
            models = (Account, InvestmentScope, InvestmentAccount, Instrument, InvestmentEvent, PriceSnapshot)
            return tuple((model.__name__, list(model.objects.order_by('pk').values())) for model in models)
        before = financial_snapshot()
        original = services.market_valuations

        def synthetic_history(projection):
            result = original(projection)
            accounts = result.get('accounts', [])
            if not accounts:
                return result
            days = sorted({0, 20, 40, 50, 80, 120, *(7 + index * 4 for index in range(10))})
            points = [{'date': (start + timedelta(days=day)).isoformat(),
                       'positions': [{'account_id': str(account['id']), 'quantity': '1',
                                      'market_value_usd': None if day == 50 else str(140000 - 175 * day)}
                                     for account in accounts], 'cash_valuations': []}
                      for day in days]
            result['portfolio_history'] = {**result.get('portfolio_history', {}), 'points': points}
            return result

        captures = os.environ.get('VYDNO_VISUAL_CAPTURES')
        baseline_dir = os.environ.get('VYDNO_VISUAL_BASELINE_DIR')
        if captures and not baseline_dir:
            self.fail('Paired visual captures require the pinned pre-fix assets')
        baseline_assets = ({name: (Path(baseline_dir) / name).read_bytes()
                            for name in ('portfolio-area.js', 'vydno-mobile.js', 'vydno-folio.css')}
                           if baseline_dir else {})
        self.assertEqual(set(baseline_assets), set(BASELINE_BLOBS) if baseline_dir else set())
        for name, body in baseline_assets.items():
            git_blob = hashlib.sha1(b'blob ' + str(len(body)).encode('ascii') + b'\0' + body).hexdigest()
            self.assertEqual(git_blob, BASELINE_BLOBS[name], name)

        def capture_baseline(browser, width, height, cookie):
            # Only three public static files differ from the pinned base SHA.
            # Auth, protected /state, financial rows and every other asset remain
            # on the genuine disposable server; this is a paired VISUAL baseline.
            context = browser.new_context(viewport={'width': width, 'height': height},
                is_mobile=True, has_touch=True, service_workers='block', reduced_motion='reduce')
            try:
                context.add_cookies([cookie])
                page = context.new_page()
                page.set_default_timeout(15000)
                errors = []
                served = set()
                page.on('pageerror', lambda error: errors.append(error.name))
                def static_route(route):
                    url = route.request.url
                    if not url.startswith(self.live_server_url + '/'):
                        route.abort()
                        return
                    path = urlsplit(url).path
                    name = path.removeprefix('/static/miniapp/')
                    if path == '/static/miniapp/' + name and name in baseline_assets:
                        route.fulfill(status=200, body=baseline_assets[name],
                            content_type='text/css' if name.endswith('.css') else 'application/javascript')
                        served.add(name)
                    else:
                        route.continue_()
                page.route('**/*', static_route)
                page.goto(self.live_server_url + '/app/?source=pwa', wait_until='networkidle')
                expect(page.locator('#appModeSwitch')).to_be_visible()
                page.evaluate(INSTRUMENT_CHART)
                with page.expect_response(lambda response: '/app/api/investments/state/' in response.url) as state:
                    page.locator('#modeInvestmentsLink').click()
                self.assertEqual(state.value.status, 200)
                self.assertEqual(len(state.value.json()['positions']), 10)
                expect(page.locator('#mobileHistory .portfolio-area-frame')).to_be_visible()
                page.evaluate('() => new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(resolve)))')
                labels = page.evaluate("""() => {
                  const entry=visualCharts.at(-1),s=entry.series.find(x=>x.data().some(p=>p.value!=null));
                  return s.priceFormatter().formatTickmarks([0,40000,80000,120000,160000]);
                }""")
                self.assertEqual(labels, ['0.00', '40000.00', '80000.00', '120000.00', '160000.00'])
                self.assertEqual(served, set(BASELINE_BLOBS))
                if captures:
                    page.evaluate('window.scrollTo(0,0)')
                    target = Path(captures) / f'chromium-{width}-synthetic-baseline.png'
                    target.parent.mkdir(parents=True, exist_ok=True)
                    page.screenshot(path=str(target), animations='disabled')
                self.assertFalse(errors, errors)
                print('MOBILE_VISUAL_BASELINE', width, 'raw_axis=true positions=10', flush=True)
            finally:
                context.close()

        with patch.object(services, 'market_valuations', side_effect=synthetic_history), sync_playwright() as pw:
            browser = pw.chromium.launch(headless=True, args=['--disable-gpu'])
            try:
                for width, height, actor in ((390, 844, 0), (320, 700, 1), (360, 744, 2)):
                    if actor < 2 and baseline_assets:
                        capture_baseline(browser, width, height, sessions[actor])
                    context = browser.new_context(viewport={'width': width, 'height': height},
                        is_mobile=True, has_touch=True, service_workers='block', reduced_motion='reduce')
                    try:
                        context.add_cookies([sessions[actor]])
                        page = context.new_page()
                        page.set_default_timeout(15000)
                        page.route('**/*', lambda route: route.continue_() if route.request.url.startswith(
                            self.live_server_url + '/') else route.abort())
                        errors = []
                        page.on('pageerror', lambda error: errors.append(error.name))
                        page.goto(self.live_server_url + '/app/?source=pwa', wait_until='networkidle')
                        if actor == 2:
                            expect(page.locator('#appModeSwitch')).to_be_hidden()
                            denied = context.request.get(self.live_server_url + '/app/api/investments/state/')
                            self.assertEqual(denied.status, 403)
                            print('MOBILE_VISUAL outsider denied HTTP 403', flush=True)
                            continue
                        page.evaluate(INSTRUMENT_CHART)
                        with page.expect_response(lambda response: '/app/api/investments/state/' in response.url) as state:
                            page.locator('#modeInvestmentsLink').click()
                        self.assertEqual(state.value.status, 200)
                        data = state.value.json()
                        self.assertEqual(len(data['positions']), 10)
                        self.assertEqual(len(data['events']), 10)
                        self.assertEqual(len(data['portfolio_history']['points']), 16)
                        expect(page.locator('#mobileHistory .portfolio-area-frame')).to_be_visible()
                        expect(page.locator('#invPortfolio .dashboard-assets > .asset-bars > li')).to_have_count(5)
                        expect(page.locator('#mobileHistory .portfolio-area-legend')).to_be_visible()
                        expect(page.locator('[data-history-period="all"]')).to_have_attribute('aria-pressed', 'true')
                        page.evaluate('() => new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(resolve)))')
                        visual = page.evaluate("""gapDay => {
                          const entry=visualCharts.at(-1),series=entry.series.find(s=>s.data().some(p=>p.value!=null));
                          const plotted=entry.series.flatMap(s=>s.data()),pane=entry.chart.paneSize(0).height;
                          const supplied=entry.series.flatMap(s=>entry.lastRuns.get(s) || []);
                          const labels=series.priceFormatter().formatTickmarks([0,40000,80000,120000,160000]);
                          return {labels,axisWidth:entry.chart.priceScale('right').width(),
                            plottedValues:[...new Set(plotted.filter(p=>Number.isFinite(p.value)).map(p=>p.value))].sort((a,b)=>a-b),
                            gap:supplied.some(p=>p.time===Date.parse(gapDay)/1000 && !Object.hasOwn(p,'value')),
                            ratio:Math.abs(series.priceToCoordinate(140000)-series.priceToCoordinate(119000))/pane,
                            zero:series.priceToCoordinate(0),pane,
                            frameHeight:document.querySelector('#mobileHistory .portfolio-area-frame').getBoundingClientRect().height,
                            overflow:document.documentElement.scrollWidth>innerWidth};
                        }""", (start + timedelta(days=50)).isoformat())
                        expected_values = sorted(int(point['positions'][0]['market_value_usd'])
                            for point in data['portfolio_history']['points']
                            if point['positions'][0]['market_value_usd'] is not None)
                        self.assertEqual(visual['plottedValues'], expected_values)
                        self.assertTrue(visual['gap'], visual)
                        labels = [label.replace('\u00a0', ' ').replace('\u202f', ' ') for label in visual['labels']]
                        self.assertEqual(labels, ['0', '40 000', '80 000', '120 000', '160 000'])
                        self.assertLess(visual['axisWidth'], 65)
                        self.assertLessEqual(visual['frameHeight'], 180)
                        self.assertFalse(visual['overflow'])
                        self.assertTrue(.10 < visual['ratio'] < .25, visual)
                        self.assertTrue(0 <= visual['zero'] <= visual['pane'], visual)
                        scrub = page.locator('#mobileHistory .portfolio-area-scrub')
                        scrub.focus()
                        scrub.press('End')
                        self.assertIn('119', scrub.get_attribute('aria-valuetext'))
                        self.assertIn('USD', scrub.get_attribute('aria-valuetext'))
                        scrub.press('Escape')
                        page.evaluate('document.activeElement?.blur()')
                        self.assertFalse(scrub.evaluate('(element) => element === document.activeElement'))
                        page.evaluate('window.scrollTo(0, 0)')
                        if captures:
                            target = Path(captures) / f'chromium-{width}-synthetic-dashboard.png'
                            target.parent.mkdir(parents=True, exist_ok=True)
                            page.screenshot(path=str(target), animations='disabled')
                        add = page.locator('[data-inv-nav="add"]')
                        expect(add).to_be_enabled()
                        add.click()
                        expect(page.locator('#invDialog[open]')).to_be_visible()
                        page.locator('[data-inv-nav="dashboard"]').click()
                        expect(page.locator('#invDialog')).to_be_hidden()
                        expect(page.locator('[data-inv-nav="dashboard"]')).to_have_attribute('aria-current', 'page')
                        expect(page.locator('#invPortfolio')).to_be_visible()
                        page.locator('#invPortfolio .dashboard-assets-more > summary').click()
                        expect(page.locator('#invPortfolio details.dashboard-assets-more[open]')).to_be_visible()
                        buttons = page.locator('#invPortfolio .dashboard-assets .asset-bar-button')
                        expect(buttons).to_have_count(10)
                        last = buttons.last
                        selected = last.get_attribute('data-position')
                        page.evaluate('window.scrollTo(0, document.scrollingElement.scrollHeight)')
                        page.evaluate('() => new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(resolve)))')
                        bounds = last.bounding_box()
                        nav = page.locator('.bottom-nav').bounding_box()
                        self.assertGreaterEqual(bounds['y'], 0, (width, bounds, nav))
                        self.assertLessEqual(bounds['y'] + bounds['height'], nav['y'] - 8,
                            (width, bounds, nav))
                        self.assertLessEqual(nav['y'] + nav['height'], height + 1, nav)
                        if captures:
                            target = Path(captures) / f'chromium-{width}-synthetic-last-position.png'
                            page.screenshot(path=str(target), animations='disabled')
                        last.click()
                        expect(page.locator('#invDialog[open] .inv-position-detail')).to_be_visible()
                        self.assertEqual(page.locator('#invPositionLots').get_attribute('data-position-key'), selected)
                        page.locator('#invClose').click()
                        expect(page.locator('#invDialog')).to_be_hidden()
                        page.locator('[data-app-mode="finance"]').click()
                        expect(page.locator('#dashboardApp')).to_be_visible()
                        with page.expect_response(lambda response: '/app/api/investments/state/' in response.url) as reopened:
                            page.locator('#modeInvestmentsLink').click()
                        self.assertEqual(reopened.value.status, 200)
                        self.assertEqual(len(reopened.value.json()['positions']), 10)
                        expect(page.locator('#invPortfolio .dashboard-assets > .asset-bars > li')).to_have_count(5)
                        self.assertFalse(errors, errors)
                        print('MOBILE_VISUAL', width, 'actor', actor + 1, 'positions=10',
                              'axis_width', visual['axisWidth'], 'ratio', visual['ratio'],
                              'last_clearance_px', round(nav['y'] - bounds['y'] - bounds['height'], 2), flush=True)
                    finally:
                        context.close()
            finally:
                browser.close()
        after = financial_snapshot()
        self.assertEqual(before, after)
        print('MOBILE_VISUAL_AUTH_PASS synthetic=true ledger_unchanged=true outsider_denied=true', flush=True)
