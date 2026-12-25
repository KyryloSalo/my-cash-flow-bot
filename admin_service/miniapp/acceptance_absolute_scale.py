"""Synthetic valuations through real PostgreSQL/authenticated PWA, not market evidence."""
import hashlib
import json
import os
from datetime import datetime, timedelta, timezone as utc
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlsplit
from django.apps import apps
from django.utils import timezone
from playwright.sync_api import sync_playwright, expect
from investments import services
from investments.models import Instrument, InvestmentScope, InvestmentAccount, InvestmentEvent, PriceSnapshot
from miniapp.acceptance_mode_navigation import CanaryModeBrowserAcceptance
from miniapp.acceptance_mobile_visuals import INSTRUMENT_CHART

BASE = 'a5da017eb13802827519e405def3eb05d312979d'
BLOB = '3d22da2c493d36a0eb88e9b18f9dfd226301c4a7'


class AbsoluteScaleAcceptance(CanaryModeBrowserAcceptance):
    def test_all_periods_absolute_scale(self):
        start = timezone.localdate() - timedelta(days=6)
        for actor in (0, 1):
            owner = self.users[actor]
            scope = InvestmentScope.objects.get(owner_user_id=owner.pk, is_demo=True)
            account = InvestmentAccount.objects.get(scope=scope)
            for index in range(10):
                day = start + timedelta(days=index % 2)
                instrument = Instrument.objects.create(scope=scope, owner_user_id=owner.pk,
                    name=f'SYNTHETIC-{index}', asset_type='stock')
                rate = {'currency':'USD','requested_date':day.isoformat(),'effective_date':day.isoformat(),
                        'value':'40','source':'synthetic-absolute-scale','override':False,
                        'raw_hash':hashlib.sha256(f'{actor}-{index}'.encode()).hexdigest()}
                InvestmentEvent.objects.create(scope=scope,account=account,owner_user_id=owner.pk,
                    kind='buy',trade_date=day,payload={'instrument_id':str(instrument.pk),
                    'currency':'USD','quantity':'1','price':'10000','fees':[],'rate_snapshots':[rate]})
                PriceSnapshot.objects.create(scope=scope,instrument=instrument,owner_user_id=owner.pk,
                    currency='USD',price=Decimal('11800'),price_date=timezone.localdate(),
                    source='synthetic-absolute-scale')
        def snapshot():
            return [(m._meta.label,list(m.objects.order_by('pk').values())) for m in apps.get_models()
                    if m._meta.app_label in {'accounts','investments','transactions','transfers','categories'}]
        cookies = [self.session_cookie(u) for u in self.users]
        before = snapshot()
        own_ids = [str(InvestmentAccount.objects.get(scope__owner_user_id=u.pk,scope__is_demo=True).pk)
                   for u in self.users[:2]]
        folder = Path(os.environ['ABSOLUTE_CAPTURES'])
        from django.core.serializers.json import DjangoJSONEncoder
        (folder/'financial-before.json').write_text(json.dumps(before,cls=DjangoJSONEncoder,sort_keys=True),encoding='utf-8')
        old = (folder/'portfolio-area-baseline.js').read_bytes()
        self.assertEqual(hashlib.sha1(b'blob '+str(len(old)).encode()+b'\0'+old).hexdigest(),BLOB)
        original = services.market_valuations
        mode = {'intraday':False}
        values = [121000,120500,None,119500,119000,118500,118000]
        def synthetic(projection):
            data = original(projection)
            accounts = data.get('accounts',[])
            def rows(value):
                return [{'account_id':str(a['id']),'quantity':'1',
                         'market_value_usd':None if value is None else str(value)} for a in accounts]
            data['portfolio_history'] = {**data.get('portfolio_history',{}),
                'start':start.isoformat(),'end':timezone.localdate().isoformat(),
                'points':[{'date':(start+timedelta(days=i)).isoformat(),'positions':rows(value),
                           'cash_valuations':[]} for i,value in enumerate(values)]}
            now = timezone.now().astimezone(utc.utc).replace(second=0,microsecond=0)
            data['portfolio_intraday'] = {'status':'available' if mode['intraday'] else 'unavailable',
                'currency':'USD','interpolated':False,'start':(now-timedelta(hours=24)).isoformat(),
                'end':now.isoformat(),'points':[{'time':(now-timedelta(hours=6-i)).isoformat(),
                'account_valuations':rows(value)} for i,value in enumerate(values)] if mode['intraday'] else []}
            return data
        from investments.state_cache import warm_cache
        def cold_valuation():
            # Process-local disposable overlay only; authorization still runs on every read.
            with warm_cache.lock:
                warm_cache.entries.clear()
        reports = []
        with patch.object(services,'market_valuations',side_effect=synthetic),sync_playwright() as pw:
            engines = (pw.chromium,) if os.environ.get('OPS_SYNTHETIC_TESTS')=='1' else (pw.chromium,pw.webkit)
            for engine in engines:
                browser = engine.launch(headless=True)
                try:
                    for actor,(width,height) in enumerate(((390,844),(320,700))):
                        for baseline in (True,False):
                            mode['intraday'] = False
                            cold_valuation()
                            ctx = browser.new_context(viewport={'width':width,'height':height},is_mobile=True,
                                has_touch=True,service_workers='block',reduced_motion='reduce')
                            try:
                                ctx.add_cookies([cookies[actor]])
                                page = ctx.new_page()
                                page.set_default_timeout(20000)
                                errors,served = [],[]
                                page.on('pageerror',lambda e:errors.append(e.name))
                                def route(r):
                                    if not r.request.url.startswith(self.live_server_url+'/'):
                                        r.abort()
                                    elif baseline and urlsplit(r.request.url).path=='/static/miniapp/capital.js':
                                        r.fulfill(status=200,body='/* legacy baseline presentation only */',content_type='application/javascript')
                                    elif baseline and urlsplit(r.request.url).path=='/static/miniapp/portfolio-area.js':
                                        served.append(True)
                                        r.fulfill(status=200,body=old,content_type='application/javascript')
                                    else:
                                        r.continue_()
                                page.route('**/*',route)
                                from miniapp.acceptance_capital_scale import instrument, absolute_period, select_period, chart
                                instrument(page)
                                page.goto(self.live_server_url+'/app/?source=pwa',wait_until='networkidle')
                                page.evaluate(INSTRUMENT_CHART.replace(
                                    'const add=chart.addSeries.bind(chart);',
                                    'const remove=chart.removeSeries.bind(chart);'
                                    'chart.removeSeries=s=>{entry.series=entry.series.filter(x=>x!==s);'
                                    'entry.lastRuns.delete(s);return remove(s)};'
                                    'const add=chart.addSeries.bind(chart);'))
                                with page.expect_response(lambda r:'/app/api/investments/state/' in r.url) as response:
                                    page.locator('#modeInvestmentsLink').click()
                                self.assertEqual(response.value.status,200)
                                data = response.value.json()
                                self.assertEqual(len(data['positions']),10)
                                self.assertEqual(len(data['events']),10)
                                self.assertEqual({str(a['id']) for a in data['accounts']},{own_ids[actor]})
                                for period in (('7',) if baseline else ('7','30','90','all','1')):
                                    if not baseline:
                                        if period=='1':
                                            select_period(page,'home','1')
                                            expect(chart(page)).to_contain_text('За цей період немає котирувань')
                                            mode['intraday'] = True
                                            cold_valuation()
                                            page.locator('vydno-capital [data-a="settings"]').click()
                                            page.locator('vydno-capital #modal [data-a="finance"]').click()
                                            with page.expect_response(lambda r:'/app/api/investments/state/' in r.url) as response:
                                                page.locator('#modeInvestmentsLink').click()
                                            data = response.value.json()
                                            self.assertEqual(data['portfolio_intraday']['status'],'available')
                                        absolute_period(self,page,period,data,values,folder,engine.name,width,reports)
                                        continue
                                    page.locator(f'[data-history-period="{period}"]').click()
                                    if period=='1':
                                        expect(page.locator('#mobileHistory .portfolio-area-empty')).to_contain_text('внутрішньоденних котирувань')
                                        mode['intraday'] = True
                                        cold_valuation()
                                        page.locator('[data-app-mode=finance]').click()
                                        with page.expect_response(lambda r:'/app/api/investments/state/' in r.url) as response:
                                            page.locator('#modeInvestmentsLink').click()
                                        data = response.value.json()
                                        self.assertEqual(data['portfolio_intraday']['status'],'available',data['portfolio_intraday'])
                                        page.locator('[data-history-period="all"]').click()
                                        page.locator('[data-history-period="1"]').click()
                                    points = data['portfolio_intraday' if period=='1' else 'portfolio_history']['points']
                                    expected = []
                                    for p in points:
                                        stamp = p.get('time',p.get('date'))
                                        value = p.get('account_valuations',p.get('positions'))[0]['market_value_usd']
                                        expected.append({'time':int(datetime.fromisoformat(stamp).replace(tzinfo=utc.utc).timestamp()),
                                                         **({} if value is None else {'value':int(value)})})
                                    expect(page.locator('#mobileHistory .portfolio-area-frame')).to_be_visible()
                                    page.evaluate('() => new Promise(r=>requestAnimationFrame(()=>requestAnimationFrame(r)))')
                                    actual = page.evaluate("""() => {
                                      const e=visualCharts.at(-1),s=e.series.find(s=>s.data().some(p=>p.value!=null));
                                      const pane=e.chart.paneSize(0).height;
                                      return {rows:e.series.flatMap(s=>e.lastRuns.get(s)||[]),pane,zero:s.priceToCoordinate(0),
                                      ratio:Math.abs(s.priceToCoordinate(121000)-s.priceToCoordinate(118000))/pane,
                                      labels:s.priceFormatter().formatTickmarks([0,40000,120000]),
                                      markers:[...document.querySelectorAll('#mobileHistory .portfolio-trade-marker')].map(b=>({start:b.dataset.tradeDate,end:b.dataset.tradeEnd,count:Number(b.dataset.tradeCount)}))};
                                    }""")
                                    self.assertEqual(sorted(actual['rows'],key=lambda p:p['time']),expected)
                                    if baseline:
                                        self.assertGreater(actual['ratio'],.5)
                                        self.assertGreater(actual['zero'],actual['pane'])
                                    else:
                                        self.assertLess(actual['ratio'],.05)
                                        self.assertTrue(0<=actual['zero']<=actual['pane'])
                                    self.assertEqual([s.replace('\u00a0',' ').replace('\u202f',' ') for s in actual['labels']],['0','40 000','120 000'])
                                    self.assertIn('USD',page.locator('#mobileHistory').inner_text())
                                    self.assertEqual([p.get('value') for p in expected],values)
                                    self.assertEqual(sum(m['count'] for m in actual['markers']),0 if period=='1' else 10)
                                    for marker in actual['markers']:
                                        matching = [e for e in data['events'] if marker['start']<=e['trade_date'][:10]<=marker['end']]
                                        self.assertEqual(len(matching),marker['count'])
                                        self.assertIn(marker['start'],{e['trade_date'][:10] for e in matching})
                                        self.assertIn(marker['end'],{e['trade_date'][:10] for e in matching})
                                    scrub = page.locator('#mobileHistory .portfolio-area-scrub')
                                    scrub.focus()
                                    scrub.press('End')
                                    readout = scrub.get_attribute('aria-valuetext') or ''
                                    self.assertIn('118',readout)
                                    self.assertIn('USD',readout)
                                    scrub.press('Home')
                                    scrub.press('ArrowRight')
                                    scrub.press('ArrowRight')
                                    self.assertIn('недоступна',scrub.get_attribute('aria-valuetext') or '')
                                    scrub.press('Escape')
                                    page.evaluate('document.activeElement?.blur()')
                                    if period=='7':
                                        page.evaluate('window.scrollTo(0,0)')
                                        page.screenshot(path=str(folder/f'{engine.name}-{width}-synthetic-{"before" if baseline else "after"}.png'),animations='disabled')
                                    actual.update(engine=engine.name,width=width,period=period,baseline=baseline,
                                                  http_points=points,expected_set_data=expected)
                                    reports.append(actual)
                                    print(f'ABSOLUTE {engine.name}-{width} period={period} baseline={baseline} ratio={actual["ratio"]:.6f} PASS',flush=True)
                                self.assertEqual(bool(served),baseline)
                                self.assertFalse(errors,errors)
                            finally:
                                ctx.close()
                    ctx = browser.new_context()
                    try:
                        ctx.add_cookies([cookies[2]])
                        self.assertEqual(ctx.request.get(self.live_server_url+'/app/api/investments/state/').status,403)
                    finally:
                        ctx.close()
                finally:
                    browser.close()
        after = snapshot()
        (folder/'financial-after.json').write_text(json.dumps(after,cls=DjangoJSONEncoder,sort_keys=True),encoding='utf-8')
        self.assertEqual(before,after)
        (folder/'measurements.json').write_text(json.dumps(reports,indent=2),encoding='utf-8')
        print('ABSOLUTE financial-full-rows unchanged outsider403=true',flush=True)
