"""Authenticated PWA journey; isolated synthetic holdings and prices only."""
import os
import re
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch
from playwright.sync_api import sync_playwright, expect
from investments import services
from investments.models import InvestmentAccount, InvestmentEvent, Instrument
from miniapp.acceptance_mode_navigation import CanaryModeBrowserAcceptance
from miniapp.yahoo_quotes import Quote
from miniapp.acceptance_trade_paths import activity, geometry, picker, capital, navigate, add_trade, open_position


class TradeAcceptance(CanaryModeBrowserAcceptance):
    def test_trade_beyond_journal_page(self):
        owner = self.users[0]
        account = InvestmentAccount.objects.get(scope__is_demo=True, owner_user_id=owner.pk)
        stock = Instrument.objects.create(scope=account.scope, owner_user_id=owner.pk,
            name='Page test', asset_type='stock', listings=[dict(ticker='PAGE', exchange='manual', currency='USD')])
        oldest = ''
        for i in range(52):
            day = '2025-01-02' if i == 0 else '2026-01-02'
            trade = InvestmentEvent.objects.create(owner_user_id=owner.pk, scope=account.scope,
                account=account, kind='buy', sequence=i, trade_date=day,
                payload=dict(instrument_id=str(stock.pk), currency='USD', fees=[], price='5',
                             quantity='2' if i == 0 else '1', note='Old lot' if i == 0 else 'New lot',
                             rate_snapshots=[dict(currency='USD', value='40', source='synthetic',
                                                  requested_date=day, effective_date=day)]))
            if not i:
                oldest = str(trade.pk)
        before = self.ledger()
        cookies = [self.session_cookie(owner) for _ in range(2)]

        def market(data):
            data['asset_price_histories'] = {f'{stock.pk}|USD': dict(currency='USD', ticker='PAGE',
                provider='synthetic', status='available', points=[{'date': '2025-01-02', 'price': '5'},
                    {'date': '2026-01-02', 'price': '5'}, {'date': '2026-12-18', 'price': '416'},
                    {'date': '2026-12-21', 'price': '415'}])}
            return data

        with patch.object(services, 'market_valuations', side_effect=market), sync_playwright() as pw:
            for engine in (pw.chromium, pw.webkit):
                browser = engine.launch()
                try:
                    ctx = browser.new_context(viewport={'width': 320, 'height': 650}, has_touch=True,
                                              reduced_motion='reduce', service_workers='block')
                    ctx.add_cookies([cookies.pop()])
                    page = ctx.new_page()
                    page.set_default_timeout(8000)
                    page.route('**/*', lambda r: r.continue_() if r.request.url.startswith(self.live_server_url+'/') else r.abort())
                    writes = []
                    page.on('request', lambda r: writes.append(r.method) if '/investments/' in r.url and r.method != 'GET' else None)
                    page.goto(self.live_server_url+'/app/?source=pwa', wait_until='networkidle')
                    with page.expect_response(lambda r: '/app/api/investments/state/' in r.url) as res:
                        page.locator('#modeInvestmentsLink').click()
                    self.assertEqual(res.value.status, 200)
                    state = res.value.json()
                    self.assertEqual(len(state['events']), 50)
                    self.assertNotIn(oldest, {e['id'] for e in state['events']})
                    self.assertEqual(len(state['chart_trades']), 52)
                    app = page.locator('vydno-capital')
                    navigate(page, 'operations')
                    with page.expect_response(lambda r: '/app/api/investments/state/' in r.url and 'kind=sell' in r.url) as filtered:
                        app.locator('[data-a="optype:sell"]').tap()
                    self.assertEqual(filtered.value.json()['events'], [])
                    expect(app.locator('#oplist [data-a^="focusop:"]')).to_have_count(0)
                    navigate(page, 'dashboard')
                    app.locator('[data-a^="asset:"]').first.tap()
                    panel = app.locator('.panel')
                    app.locator('[data-a="range:asset:0"]').tap()
                    expect(panel.locator('.chart')).to_contain_text('Доступні лише денні ціни · 2026-12-21')
                    expect(panel.locator('.number')).to_have_text('$415,00')
                    expect(panel.locator('.delta .amount')).to_have_text('−$1,00')
                    expect(panel.locator('.delta .gain')).to_have_text('−0,24%')
                    expect(panel.locator('.delta')).to_contain_text('21.12.2026')
                    print('TRADE', engine.name, '1D daily close: 415 vs 416, -1, -0.24%, dated', flush=True)
                    app.locator('[data-a="range:asset:5"]').tap()
                    panel.locator('.chart details summary').tap()
                    panel.locator('.chart details button').filter(has_text='2025-01-02').tap()
                    expect(panel.locator(f'[data-a="raw:{oldest}"]')).to_be_visible()
                    expect(panel).to_contain_text('Old lot')
                    expect(panel.locator('.number')).to_contain_text('10,00')
                    panel.locator('[data-a="back"]').tap()
                    expect(panel.locator('[data-a^="focusop:"]')).to_have_count(52)
                    panel.locator(f'[data-a="focusop:{oldest}"]').tap()
                    panel.locator(f'[data-a="raw:{oldest}"]').tap()
                    expect(page.locator('#invDialog[open]')).to_contain_text('PAGE')
                    self.assertFalse(writes)
                    print('TRADE', engine.name, '52 trades: exact old note, amount and full details, no writes', flush=True)
                finally:
                    browser.close()
        self.assertEqual(before, self.ledger())

    def test_portfolio_choices(self):
        folder = Path(os.environ['TRADE_CAPTURES'])
        empty, multiple = self.users[:2]
        InvestmentAccount.objects.filter(scope__is_demo=True, owner_user_id=empty.pk).update(archived_at=datetime.now(timezone.utc))
        first = InvestmentAccount.objects.get(scope__is_demo=True, owner_user_id=multiple.pk)
        second = InvestmentAccount.objects.create(scope=first.scope, owner_user_id=multiple.pk,
            broker='DEMO USD', name='Інший рахунок', cash_mode='incomplete')
        cookies = [self.session_cookie(user) for user in (empty, multiple, empty, multiple)]
        initial = self.ledger()
        with sync_playwright() as pw:
            for engine, theme in ((pw.chromium, 'light'), (pw.webkit, 'dark')):
                browser = engine.launch(headless=True)
                try:
                    for count in (0, 2):
                        ctx = browser.new_context(color_scheme=theme, is_mobile=True, has_touch=True,
                            reduced_motion='reduce', service_workers='block', viewport={'width':320, 'height':650})
                        ctx.add_cookies([cookies.pop(0)])
                        page = ctx.new_page()
                        page.set_default_timeout(8000)
                        page.route('**/*', lambda r: r.continue_() if r.request.url.startswith(self.live_server_url+'/') else r.abort())
                        page.goto(self.live_server_url+'/app/?source=pwa', wait_until='networkidle')
                        loc = page.locator
                        with page.expect_response(lambda r:'/app/api/investments/state/' in r.url) as res:
                            loc('#modeInvestmentsLink').click()
                        self.assertEqual(len(res.value.json()['accounts']),count)
                        def shot(label):
                            self.assertTrue(page.evaluate('document.documentElement.scrollWidth<=innerWidth+1'))
                            page.screenshot(path=folder/f'{engine.name}-{label}.png', animations='disabled')
                        expect(loc('[data-inv-nav=add]')).to_be_enabled()
                        if not count:
                            shot('empty')
                        add_trade(page)
                        expect(loc('#invAddWorkspace [data-add-account]')).to_have_count(count)
                        if not count:
                            expect(loc('#invAddWorkspace')).to_contain_text('Додайте рахунок')
                            loc('#invAddWorkspace [data-inv-action=account]').click()
                            expect(loc('#invCommandForm [name=name]')).to_be_visible()
                            shot('first-account')
                            expect(loc('#invCommandForm')).not_to_contain_text('cash-історії')
                            button = loc('#invCommandForm [type=submit]')
                            button.scroll_into_view_if_needed()
                            button.tap(trial=True,timeout=3000)
                        else:
                            loc(f'[data-add-account="{first.pk}"]').click()
                            portfolio = loc('[data-portfolio]')
                            expect(portfolio).to_have_value(str(first.pk))
                            portfolio.select_option(str(second.pk))
                            expect(loc('#invAssetPicker')).to_have_attribute('data-account-id',str(second.pk))
                            loc('#invClose').click()
                            add_trade(page)
                            expect(portfolio).to_have_value(str(second.pk))
                            shot('selected')
                            loc('#invClose').click()
                            for tab in ('portfolio','operations','tax'):
                                navigate(page, tab)
                                if capital(page):
                                    expect(loc('vydno-capital main')).to_be_visible()
                                else:
                                    expect(loc(f'[data-inv-panel={tab}]')).to_be_visible()
                                shot(tab)
                            add_trade(page)
                            loc('#invAssetPicker details summary').first.click() if not capital(page) else loc('#invAssetPicker [data-mode=more]').tap()
                            shot('menu')
                        ctx.close()
                    print('TRADE', engine.name, theme, 'zero active, empty, multiple, retained switch and tabs', flush=True)
                finally:
                    browser.close()
        self.assertEqual(initial, self.ledger())

    def test_journey(self):
        folder = Path(os.environ['TRADE_CAPTURES'])
        before = os.environ['TRADE_STAGE'] == 'before'
        owner = self.users[0]
        acct = InvestmentAccount.objects.get(scope__is_demo=True, owner_user_id=owner.pk)
        acct.name = 'Портфель 1'
        acct.cash_mode = 'complete'
        acct.opening_cash = [{'amount': '50000', 'currency': 'USD', 'date': '2024-01-01'}]
        acct.save()
        name = 'iShares Core S&P 500 UCITS ETF USD (Acc)'
        def asset(ticker, label, kind):
            return Instrument.objects.create(scope=acct.scope, owner_user_id=owner.pk, name=label, asset_type=kind,
                listings=[{'ticker': ticker, 'exchange': 'yahoo', 'currency': 'USD', 'mic': ''}])
        msft = asset('MSFT', 'Microsoft', 'stock')
        cspx = asset('CSPX.L', name, 'etf')
        cspx.isin = 'IE00B5BMR087'
        cspx.save(update_fields=['isin'])
        if not before:
            for mic, currency in [('XETR','EUR'), ('XLON','GBP')]:
                Instrument.objects.create(scope=acct.scope, owner_user_id=owner.pk, name='Дві біржі',
                    asset_type='stock', listings=[dict(ticker='DUAL', exchange='manual', mic=mic, currency=currency)])
        for num, (day, kind, qty) in enumerate([('2026-11-11','buy','26.90648673'), ('2026-12-03','sell','2.2307137')]):
            InvestmentEvent.objects.create(owner_user_id=owner.pk, scope=acct.scope, account=acct, trade_date=day, kind=kind,
                sequence=num, payload={'quantity':qty, 'instrument_id':str(msft.pk), 'price':'410', 'currency':'USD', 'fees':[],
                    'rate_snapshots':[{'currency':'USD','source':'synthetic','value':'40','requested_date':day,'effective_date':day}]})
        initial = self.ledger()
        quoted = Quote('CSPX.L', Decimal('792.91'), 'USD', datetime(2026, 12, 21, 18, tzinfo=timezone.utc))
        catalog = [{'symbol':'CSPX.AS','asset_type':'etf','name':name,'exchange':'AMS'}]
        def market(data):
            for value in data['valuations']:
                if value['instrument_id'] == str(cspx.pk):
                    value.update(price='792.91', valuation_date='2026-12-21',
                                 market_value=str(Decimal(value['quantity']) * quoted.price))
            points = [{'date':(date(2026,12,21)-timedelta(days=j)).isoformat(), 'price':str(415+j%7)} for j in reversed(range(501)) if j not in (18,40)]
            data['asset_price_histories'] = {f'{msft.pk}|USD':{'ticker':'MSFT','currency':'USD','provider':'synthetic','points':points,'max_gap_days':4},
                f'{cspx.pk}|USD':{'ticker':'CSPX.L','currency':'USD','provider':'synthetic','points':[{'date':'2026-12-03','price':'780.00'},{'date':'2026-12-21','price':'792.91'}]}}
            return data
        def closes(provider, symbol):
            self.assertEqual(provider, 'yahoo')
            return {'zone':'Europe/London','weekday_sessions':True,'session_end':None,
                    'points':{day:{'currency':'USD','price':value,'source':'yahoo_daily_close','as_traded':True}
                              for day,value in [('2026-12-03','780.00'), ('2026-12-04','781.00')]}}
        def intraday(provider, symbol):
            now = (datetime.now(timezone.utc) - timedelta(days=1)).replace(hour=17, minute=0, second=0, microsecond=0)
            while now.weekday() >= 5:
                now -= timedelta(days=1)
            times = [(now-timedelta(minutes=m)).isoformat() for m in (10, 5)]
            return {'status':'available', 'zone':'America/New_York', 'symbol':symbol, 'provider':provider,
                    'currency':'USD', 'stale':False, 'points':[{'time':t, 'as_of':t, 'price':price}
                        for t, price in zip(times, ('410.00', '410.25'))]}
        cookies = [self.session_cookie(owner) for _ in range(4)]
        saved_count = 0
        with patch.object(services,'market_valuations',side_effect=market), patch('investments.views.cached_yahoo_search',side_effect=lambda q:catalog if q=='CSPX.AS' else []), \
                patch('investments.trade_close._load',side_effect=closes), \
                patch('investments.intraday_market.provider_intraday',side_effect=intraday), \
                patch('investments.views.get_cached_quote',side_effect=lambda symbol,**kw: Quote(symbol,quoted.price,'USD',quoted.as_of)), \
                patch('investments.views.quote_retry_after',return_value=None), sync_playwright() as pw:
            for engine in (pw.chromium, pw.webkit):
                browser = engine.launch(headless=True)
                try:
                    ctx = browser.new_context(is_mobile=True, has_touch=True, reduced_motion='reduce', service_workers='block', viewport={'width':390,'height':844})
                    ctx.add_cookies([cookies.pop()])
                    page = ctx.new_page()
                    page.set_default_timeout(8000)
                    errors = []
                    page.on('pageerror',lambda e: errors.append(e.name))
                    commits = []
                    page.on('request', lambda req: commits.append(1) if '/investments/commit/' in req.url else None)
                    page.route('**/*', lambda r: r.continue_() if r.request.url.startswith(self.live_server_url+'/') else r.abort())
                    page.goto(self.live_server_url+'/app/?source=pwa',wait_until='networkidle')
                    loc = page.locator
                    with page.expect_response(lambda r:'/app/api/investments/state/' in r.url) as res:
                        loc('#modeInvestmentsLink').click()
                    self.assertEqual(res.value.status,200)
                    # Read-only CAPITAL screen first; legacy detail remains an explicit
                    # user-reachable parity path, not a hidden-shell click.
                    expect(loc('vydno-capital [data-a^="asset:"], [data-position]:visible').first).to_be_visible()
                    if capital(page):
                        app = loc('vydno-capital')
                        app.locator(f'[data-a^="asset:"][data-a*="{msft.pk}"]').first.tap()
                        for index in range(6):
                            control = app.locator(f'[data-a="range:asset:{index}"]')
                            if index == 0:
                                with page.expect_response(lambda r: 'trade-close/' in r.url and 'interval=5m' in r.url) as session:
                                    control.tap()
                                bars = session.value.json()['points']
                                self.assertEqual([b['price'] for b in bars], ['410.00', '410.25'])
                                panel = app.locator('.panel')
                                expect(panel.locator('.chart svg').first).to_have_attribute('aria-label', re.compile('410,25'))
                                expect(panel.locator('.number')).to_have_text('$410,25')
                                expect(panel.locator('.delta .gain')).to_have_text('+0,06%')
                                expect(panel.locator('.delta .amount')).to_have_text('+$0,25')
                                session_day = date.fromisoformat(bars[-1]['time'][:10])
                                expect(panel.locator('.delta')).to_contain_text(session_day.strftime('%d.%m.%Y'))
                                print('TRADE', engine.name, '1D session: 410.25 vs 410, +0.25, +0.06%, dated', flush=True)
                            else:
                                control.tap()
                            expect(control).to_have_attribute('aria-pressed', 'true')
                        app.locator('[data-a="calendar:asset"]').first.tap()
                        app.locator('#start').fill('2026-11-30')
                        app.locator('#end').fill('2026-12-06')
                        app.locator('[data-a="dates:asset"]').tap()
                        expect(app.locator('[data-a="calendar:asset"]').first).to_have_attribute('aria-pressed', 'true')
                        expect(app.locator('.panel [data-a^="focusop:"]')).to_have_count(1)
                        expect(app.locator('.panel [data-a^="focusop:"]')).to_contain_text('2,2307137')
                        body = app.locator('.panelbody')
                        scroll = body.evaluate('el => { el.scrollTop = 124; return el.scrollTop; }')
                        self.assertGreater(scroll, 0)
                        app.locator('[data-a="close"]').tap()
                        app.locator(f'[data-a^="asset:"][data-a*="{msft.pk}"]').first.tap()
                        expect(app.locator('.ranges [data-a="calendar:asset"]')).to_have_attribute('aria-pressed', 'true')
                        expect(app.locator('.panel .link[data-a="calendar:asset"]')).to_have_text('30.11.2026 — 06.12.2026')
                        expect(app.locator('.panel [data-a^="focusop:"]')).to_have_count(1)
                        self.assertEqual(body.evaluate('el => el.scrollTop'), scroll)
                        print('TRADE', engine.name, 'reopened MSFT custom range and scroll', scroll, flush=True)
                        app.locator('[data-a="close"]').tap()
                        self.assertFalse(commits)
                        print('TRADE', engine.name, 'CAPITAL six asset presets and inclusive MSFT week: one sale, no writes', flush=True)
                    open_position(page, msft.pk)
                    expect(loc('#assetPriceHistory svg')).to_be_visible()
                    def capture(screen):
                        for width, height in [(320,650),(360,780),(375,812),(390,844),(414,896),(430,932),(768,1024),(1440,900)]:
                            page.set_viewport_size({'width':width,'height':height})
                            if not before and screen == 'MSFT':
                                page.evaluate('''async () => {
                                  await document.fonts.ready;
                                  await new Promise(done => requestAnimationFrame(() => requestAnimationFrame(() => done())));
                                }''')
                                if capital(page):
                                    periods = loc('#assetPriceHistory .history-periods')
                                    expect(periods.locator('[data-asset-period]')).to_have_count(6)
                                    self.assertTrue(periods.evaluate('''el => {
                                      const bounds = el.closest('#assetPriceHistory').getBoundingClientRect();
                                      return [...el.querySelectorAll('button')].every(b => {
                                        const r = b.getBoundingClientRect();
                                        return r.width >= 44 && r.height >= 44 && b.scrollWidth <= b.clientWidth + 1 &&
                                          r.left >= Math.max(0, bounds.left) && r.right <= Math.min(innerWidth, bounds.right);
                                      });
                                    }'''), f'{engine.name} {width} clipped asset periods')
                                qty = loc('.inv-position-metrics > div:last-child dd')
                                expect(qty).to_contain_text('24,67577303')
                                self.assertTrue(qty.evaluate('''el=>{
                                  const range=document.createRange(); range.selectNodeContents(el);
                                  return range.getClientRects().length===1 && el.scrollWidth<=el.clientWidth+1;
                                }'''), f'{engine.name} {width} split quantity')
                                for row in loc('.inv-position-history-qty').all():
                                    self.assertTrue(row.evaluate('''el=>el.scrollWidth<=el.clientWidth+1 &&
                                      el.getBoundingClientRect().right<el.nextElementSibling.getBoundingClientRect().left'''),
                                      f'{engine.name} {width} overlapping units')
                            page.screenshot(path=folder/f'{engine.name}-{width}-{screen}.png',animations='disabled')
                        page.set_viewport_size({'width':390,'height':844})
                    capture('MSFT')
                    if not before:
                        chart = loc('#assetPriceHistory')
                        chart.locator('[data-asset-period="1"]').click()
                        expect(chart.locator('output')).to_contain_text('UTC')
                        expect(chart.locator('output')).to_contain_text('410,25')
                        chart.locator('[data-calendar]').click()
                        calendar = loc('.investment-period-dialog')
                        calendar.locator('[name=from]').fill('2026-11-30')
                        calendar.locator('[name=to]').fill('2026-12-06')
                        calendar.get_by_role('button',name='Застосувати').click()
                        expect(loc('.inv-position-history [data-event]:visible')).to_have_count(1)
                        expect(loc('.inv-position-history [data-event]:visible')).to_contain_text('2,2307137')
                        chart.locator('.chart-unplotted-trades summary').click()
                        expect(chart.locator('[data-chart-trade-id]')).to_have_count(1)
                        page.screenshot(path=folder/f'{engine.name}-MSFT-week.png')
                        saved_scroll = page.evaluate('() => window.scrollY')
                        loc('#invClose').click()
                        self.assertAlmostEqual(page.evaluate('() => window.scrollY'), saved_scroll, delta=1)
                        open_position(page, msft.pk)
                        expect(chart.locator('[data-calendar]')).to_have_attribute('aria-pressed','true')
                        print('TRADE',engine.name,'1D completed 5m, MSFT custom week and unpriced sale, range restored',flush=True)
                    print('TRADE',engine.name,'MSFT periods',loc('[data-asset-period]').all_text_contents(),flush=True)
                    loc('#invClose').click()
                    add_trade(page)
                    if before:
                        loc('[data-add-account]').first.click()
                    expect(loc('#invAddAssetSearch')).to_be_focused() if not before else None
                    if not before:
                        picker(page, folder, engine.name)
                        add_trade(page)
                    loc('#invAddAssetSearch').fill('CSPX.AS')
                    loc('[data-global-symbol="CSPX.AS"]').click()
                    expect(loc('#invCommandForm')).to_be_visible()
                    print('TRADE catalog action',loc('#invCommandForm').get_attribute('data-action'),flush=True)
                    capture('search')
                    loc('#invClose').click()
                    add_trade(page)
                    if before:
                        loc('[data-add-account]').first.click()
                    loc('[data-add-instrument]').filter(has_text='CSPX.L').first.click()
                    if before:
                        loc('[data-trade-kind=buy]').click()
                    if not before:
                        group = loc('#invCommandForm .buy-value')
                        for width in (320, 390):
                            page.set_viewport_size({'width': width, 'height': 844})
                            for mode in ('amount', 'quantity'):
                                group.locator(f'[data-mode={mode}]').tap()
                                expect(group.locator(f'[name={mode}]')).to_be_visible()
                                gap = group.locator(f'[name={mode}]').evaluate('''input =>
                                    input.getBoundingClientRect().top -
                                    input.closest('.buy-value').querySelector('.tabs').getBoundingClientRect().bottom
                                ''')
                                print('GAP', engine.name, width, mode, gap, flush=True)
                                group.screenshot(path=folder / f'{engine.name}-{width}-{mode}.png')
                                self.assertAlmostEqual(gap, 12, delta=1)
                                self.assertLessEqual(group.evaluate('el => el.scrollWidth - el.clientWidth'), 1)
                    loc('#invCommandForm [name=quantity]').fill('10')
                    loc('#invCommandForm [name=trade_date]').fill('2026-12-03')
                    if not before:
                        expect(loc('#quickHint')).to_contain_text('Орієнтовно · закриття 03.12')
                        expect(loc('[data-summary]')).to_contain_text(re.compile(r'7\s?800,00\s*USD'))
                        # Measure after prepare: a warning can grow the sticky summary over the quote.
                        expect(loc('.quick-trade .actions .inv-warning').first).to_be_visible()
                        page.set_viewport_size({'width':320,'height':640})
                        expect(loc('.quick-trade [type=submit]')).to_be_enabled()
                        # WebKit can still be laying out the previous viewport after a resize.
                        viewport = page.evaluate('''async () => {
                          await document.fonts.ready;
                          await new Promise(done => requestAnimationFrame(() => requestAnimationFrame(() => done())));
                          return [innerWidth, innerHeight];
                        }''')
                        self.assertEqual(viewport, [320, 640])
                        bounds = loc('.quick-trade').evaluate('''f => {
                          const box = s => f.querySelector(s).getBoundingClientRect();
                          return [box('.panelbody').top, box('[name=price]').top,
                                  box('#quickHint').bottom, box('.actions').top];
                        }''')
                        self.assertLessEqual(bounds[0], bounds[1], 'clipped price field')
                        self.assertLessEqual(bounds[2], bounds[3], 'hidden price hint')
                        page.set_viewport_size({'width':390,'height':844})
                        self.assertFalse(commits)
                    capture('CSPX')
                    print('TRADE',engine.name,'trade price',repr(loc('#invCommandForm [name=price]').input_value()),'errors',errors,flush=True)
                    if before:
                        loc('#invCommandForm [name=price]').fill('779,50')
                        loc('#invCommandForm [type=submit]').click()
                        expect(loc('#invConfirm')).to_be_visible()
                        print('TRADE Add > account > CSPX.L > buy > verify > confirm visible',flush=True)
                    else:
                        form = loc('.quick-trade')
                        form.locator('[name=price]').fill('779,50')
                        form.locator('summary').click()
                        form.locator('[name=fee_amount]').fill('1,00')
                        form.locator('summary').click()
                        expect(loc('[data-summary]')).to_contain_text(re.compile(r'7\s?796,00\s*USD'))
                        self.assertFalse(commits)
                        def state():
                            response = ctx.request.get(self.live_server_url+'/app/api/investments/state/')
                            self.assertEqual(response.status, 200)
                            return response.json()
                        base = state()
                        def readback(count, debit):
                            data = state()
                            rows = [r for r in data['events'] if r.get('instrument_id') == str(cspx.pk)]
                            self.assertEqual(len(rows),saved_count+count)
                            self.assertEqual(Decimal(base['cash'][str(acct.pk)]['USD'])-Decimal(data['cash'][str(acct.pk)]['USD']), Decimal(debit))
                            self.assertEqual(sum(i['id']==str(cspx.pk) for i in data['instruments']),1)
                            self.assertEqual([Decimal(p['quantity']) for p in data['positions'] if p['instrument_id']==str(cspx.pk)], [Decimal(saved_count//2)*11+9+count])
                            self.assertEqual(sum(Decimal(r['price'])==Decimal('779.50') and not r.get('price_estimate') for r in rows),saved_count//2+1)
                            return rows
                        button = form.locator('[type=submit]')
                        expect(button).to_have_text('Зберегти покупку')
                        geometry(page, folder, engine.name)
                        button.click()
                        expect(loc('.inv-position-detail')).to_be_visible()
                        expect(loc('#invDialogTitle')).to_contain_text('CSPX.L')
                        expect(loc('#assetPriceHistory svg')).to_be_visible()
                        self.assertEqual(len(commits),1)
                        readback(1,7796)
                        print('TRADE',engine.name,'Add > CSPX.L > Save: 3 actions, + qty/date, price override & fee separately; 7800.00 -> 7796.00; commit x1',flush=True)
                        loc('#invClose').click()
                        add_trade(page)
                        loc('[data-add-instrument]').filter(has_text='CSPX.L').first.click()
                        form.locator('[name=quantity]').fill('1')
                        form.locator('[name=trade_date]').fill('2026-12-05')
                        expect(loc('#quickHint')).to_contain_text('Останнє закриття 04.12')
                        expect(form.locator('[name=price]')).to_have_value('')
                        loc('#quickHint button').click()
                        expect(form.locator('[name=trade_date]')).to_have_value('2026-12-05')
                        expect(loc('[data-summary]')).to_contain_text(re.compile(r'781,00\s*USD'))
                        def lose_response(route):
                            result = route.fetch()
                            self.assertEqual(result.status,200)
                            route.abort()
                        page.route('**/investments/commit/',lose_response,times=1)
                        button.click()
                        expect(button).to_have_text('Повторити запит')
                        readback(2,8577)
                        button.click()
                        expect(loc('.inv-position-detail')).to_be_visible()
                        page.goto('about:blank')
                        ctx.clear_cookies()
                        ctx.add_cookies([cookies.pop()])
                        page.goto(self.live_server_url+'/app/?source=pwa',wait_until='networkidle')
                        loc('#modeInvestmentsLink').click()
                        expect(loc('vydno-capital [data-a^="asset:"], [data-position]:visible').first).to_be_visible()
                        rows = readback(2,8577)
                        self.assertEqual(sum(r.get('price_estimate',{}).get('date')=='2026-12-04' and r['trade_date']=='2026-12-05' for r in rows),saved_count//2+1)
                        print('TRADE',engine.name,'repeat with dropped response, retry, separate session: one position, two buys, debit 8577',flush=True)
                        saved_count += 2
                        if capital(page):
                            before_price = state()['revision'], len(commits)
                            app.locator(f'[data-a^="asset:"][data-a*="{cspx.pk}"]').first.tap()
                            app.locator('[data-a="price"]').tap()
                            price_form = loc('#invCommandForm[data-action=price]')
                            expect(price_form.locator('[name=instrument_id]')).to_have_value(str(cspx.pk))
                            expect(price_form.locator('[name=currency]')).to_have_value('USD')
                            expect(price_form.locator('[name=price]')).to_have_value(re.compile(r'^792[.,]910*$'))
                            expect(loc('#invDialogTitle')).to_have_text('Оновити ціну')
                            price_form.locator('[name=price]').fill('792,92')
                            page.screenshot(path=folder/f'{engine.name}-update-price.png')
                            price_form.locator('[type=submit]').tap()
                            expect(loc('#invConfirm')).to_be_visible()
                            page.once('dialog',lambda d: d.accept())
                            loc('#invClose').click()
                            self.assertEqual((state()['revision'], len(commits)), before_price)
                            print('TRADE', engine.name, 'CSPX.L manual price preview and cancel: no writes', flush=True)
                        activity(page,state,str(acct.pk),str(cspx.pk),folder,engine.name)
                    self.assertFalse(errors)
                except Exception:
                    print('TRADE',engine.name,'errors',errors,'validation',loc('#invFormError').all_text_contents()[:1], 'summary',loc('[data-summary]').all_text_contents()[:1],flush=True)
                    raise
                finally:
                    browser.close()
        final = self.ledger()
        self.assertEqual(initial[0],final[0])
        self.assertEqual(InvestmentEvent.objects.filter(deleted_at__isnull=True).count(),initial[2]+saved_count)
        self.assertEqual(final[2], initial[2]+saved_count+(0 if before else 2))
        self.assertEqual(initial[3],final[3])
        self.assertEqual(Instrument.objects.count(), 2 if before else 4)
        self.assertEqual(InvestmentEvent.objects.filter(scope=acct.scope,deleted_at__isnull=True).count(),2+saved_count)
        self.assertFalse(before,'Regression: extra steps, empty historical price and no custom period')
