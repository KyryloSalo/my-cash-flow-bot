"""Synthetic valuations through real PostgreSQL/authenticated PWA, not market evidence."""
import hashlib
import json
import os
from datetime import timedelta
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



class AssetScaleAcceptance(CanaryModeBrowserAcceptance):
    def test_all_asset_periods(self):
        start = timezone.localdate() - timedelta(days=20)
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
                    'currency':'USD','quantity':'1','price':'100','fees':[],'rate_snapshots':[rate]})
                PriceSnapshot.objects.create(scope=scope,instrument=instrument,owner_user_id=owner.pk,
                    currency='USD',price=Decimal('97.5'),price_date=timezone.localdate(),
                    source='synthetic-absolute-scale')
        def snapshot():
            return [(m._meta.label,list(m.objects.order_by('pk').values())) for m in apps.get_models()
                    if m._meta.app_label in {'accounts','investments','transactions','transfers','categories'}]
        cookies = [self.session_cookie(u) for u in self.users]
        before = snapshot()
        own_ids = [str(InvestmentAccount.objects.get(scope__owner_user_id=u.pk,scope__is_demo=True).pk)
                   for u in self.users[:2]]
        folder = Path(os.environ['ASSET_CAPTURES'])
        from django.core.serializers.json import DjangoJSONEncoder
        (folder/'financial-before.json').write_text(json.dumps(before,cls=DjangoJSONEncoder,sort_keys=True),encoding='utf-8')
        old = (folder/'vydno-mobile-baseline.js').read_bytes()
        original = services.market_valuations
        start = timezone.localdate() - timedelta(days=20)
        prices = ['100','99.5','98','97.5']
        points = [{'date':(start+timedelta(days=i)).isoformat(),'price':v} for i,v in zip((0,1,19,20),prices)]
        def synthetic(projection):
            data = original(projection)
            data['asset_price_histories'] = {str(i['id'])+'|USD': {
                'ticker':i['name'],'currency':'USD','provider':'synthetic-asset-scale',
                'points':points,'max_gap_days':4,'status':'available'} for i in data.get('instruments',[])}
            return data
        reports = []
        with patch.object(services,'market_valuations',side_effect=synthetic),sync_playwright() as pw:
            engine_name = os.environ.get('ASSET_BROWSER_ENGINE','chromium')
            browser = getattr(pw,engine_name).launch(headless=True,
                args=['--disable-gpu'] if engine_name=='chromium' else [])
            try:
                for actor,width in enumerate((390,320)):
                    for baseline in (True,False):
                        from investments.state_cache import warm_cache
                        with warm_cache.lock:
                            warm_cache.entries.clear()
                        ctx = browser.new_context(viewport={'width':width,'height':844},is_mobile=True,
                            has_touch=True,service_workers='block',reduced_motion='reduce')
                        try:
                            ctx.add_cookies([cookies[actor]])
                            page = ctx.new_page()
                            errors=[]
                            page.on('pageerror',lambda e:errors.append(e.name))
                            def route(r):
                                if not r.request.url.startswith(self.live_server_url+'/'):
                                    r.abort()
                                elif baseline and urlsplit(r.request.url).path=='/static/miniapp/capital.js':
                                    r.fulfill(status=200,body='/* legacy baseline presentation only */',content_type='application/javascript')
                                elif baseline and urlsplit(r.request.url).path=='/static/miniapp/vydno-mobile.js':
                                    r.fulfill(status=200,body=old,content_type='application/javascript')
                                else:
                                    r.continue_()
                            page.route('**/*',route)
                            page.add_init_script("""Object.defineProperty(window,'renderAssetPriceHistory',{
                              configurable:true,get(){return this.__assetRenderer},set(fn){
                                this.__assetRenderer=(node,args)=>{window.__assetArgs=args;return fn(node,args)};
                              }});""")
                            from miniapp.acceptance_capital_scale import instrument, asset_periods
                            instrument(page)
                            page.goto(self.live_server_url+'/app/?source=pwa',wait_until='networkidle')
                            with page.expect_response(lambda r:'/app/api/investments/state/' in r.url) as response:
                                page.locator('#modeInvestmentsLink').click()
                            self.assertEqual(response.value.status,200)
                            data=response.value.json()
                            self.assertEqual(len(data['positions']),10)
                            self.assertEqual({str(a['id']) for a in data['accounts']},{own_ids[actor]})
                            if not baseline:
                                asset_periods(self,page,data,points,start,folder,engine_name,width,reports)
                                self.assertFalse(errors,errors)
                                continue
                            expect(page.locator('[data-position]').first).to_be_visible()
                            page.locator('[data-position]').first.click()
                            chart=page.locator('#assetPriceHistory')
                            expect(chart.locator('svg')).to_be_visible()
                            overview = page.locator('.inv-position-overview')
                            self.assertEqual(overview.locator('.inv-position-total dd').inner_text().replace('\u00a0',' '), '97,50 USD')
                            self.assertEqual(overview.locator('[data-tone="negative"]').inner_text().replace('\u00a0',' '), '-2,50 USD')
                            for period in ('30','90','all'):
                                chart.locator(f'[data-asset-period="{period}"]').click()
                                self.assertEqual(chart.locator('[aria-pressed="true"]').get_attribute('data-asset-period'),period)
                                actual=chart.evaluate(r"""node=>{
                                  const svg=node.querySelector('svg'),path=svg.querySelector('.history-line');
                                  const ys=[...path.getAttribute('d').matchAll(/[ML]\s*[-\d.]+[, ]+([-\d.]+)/g)].map(m=>Number(m[1]));
                                  return {path:path.getAttribute('d'),ratio:(Math.max(...ys)-Math.min(...ys))/124,
                                    ticks:[...svg.querySelectorAll('.history-axis text')].map(t=>t.textContent),
                                    gap:!!node.querySelector('.asset-history-gap'),
                                    samples:node.querySelector('.history-samples').textContent,
                                    trades:[...node.querySelectorAll('[data-asset-trade]')].map(b=>b.dataset.assetTrade)};
                                }""")
                                svg=chart.locator('svg')
                                svg.focus()
                                svg.press('Home')
                                self.assertEqual(chart.locator('output strong').inner_text().replace('\u00a0',' '),'100,00 USD')
                                self.assertEqual(chart.locator('output span').inner_text(),start.strftime('%d.%m.%y'))
                                svg.press('ArrowRight')
                                self.assertEqual(chart.locator('output strong').inner_text().replace('\u00a0',' '),'99,50 USD')
                                svg.press('ArrowRight')
                                self.assertEqual(chart.locator('output strong').inner_text().replace('\u00a0',' '),'98,00 USD')
                                self.assertEqual(actual['trades'],['buy'])
                                selected=page.evaluate('() => ({instrument:__assetArgs.instrumentId,account:__assetArgs.accountId})')
                                matching=[e for e in data['events'] if e.get('instrument_id')==selected['instrument'] and e.get('account_id')==selected['account'] and e['kind']=='buy']
                                self.assertEqual(len(matching),1)
                                self.assertEqual(chart.locator('[data-asset-trade]').get_attribute('data-trade-date'),matching[0]['trade_date'][:10])
                                self.assertEqual(chart.locator('[data-asset-trade]').get_attribute('data-trade-count'),'1')
                                self.assertEqual(actual['path'].count('L'),2)
                                svg.press('End')
                                self.assertEqual(chart.locator('output strong').inner_text().replace('\u00a0',' '),'97,50 USD')
                                self.assertEqual(chart.locator('output span').inner_text(),timezone.localdate().strftime('%d.%m.%y'))
                                self.assertIn('USD',chart.locator('output').inner_text())
                                # The real scrub handler must still report a missing provider interval.
                                box=svg.bounding_box()
                                svg.click(position={'x':box['width']*203/360,'y':box['height']*80/184})
                                self.assertIn('недоступна',chart.locator('output').inner_text())
                                svg.focus()
                                svg.press('End')
                                chart.locator('[data-asset-trade]').click()
                                expect(chart.locator(':scope > .history-trades-detail')).to_be_visible()
                                svg.focus()
                                svg.press('End')
                                self.assertTrue(actual['gap'])
                                self.assertEqual(actual['path'].count('M'),2)
                                self.assertEqual(data['asset_price_histories'][data['positions'][0]['instrument_id']+'|USD']['points'],points)
                                self.assertNotIn('0',prices)
                                page.screenshot(path=str(folder/f'{engine_name}-{width}-{period}-{"before" if baseline else "after"}.png'),animations='disabled')
                                actual.update(engine=engine_name,width=width,period=period,baseline=baseline)
                                reports.append(actual)
                                (folder/'measurements.json').write_text(json.dumps(reports,indent=2),encoding='utf-8')
                                print(f'ASSET engine={engine_name} width={width} period={period} baseline={baseline} ratio={actual["ratio"]:.6f}',flush=True)
                                if baseline:
                                    self.assertGreater(actual['ratio'],.5)
                                    self.assertNotIn('0',actual['ticks'])
                                else:
                                    self.assertGreater(actual['ratio'],.5)
                                    self.assertNotIn('0',actual['ticks'])
                            if not baseline:
                                # Supplemental component edge fixtures, explicitly not provider/browser-state evidence.
                                edge_results=page.evaluate("""() => {
                                  const saved=window.__assetArgs,key=saved.instrumentId+'|'+saved.currency;
                                  const cases=[['flat',['100','100']],['single',['100']],['micro',['0.00000001','0.00000000975']],['zero',['0']],['crypto',['100','97.5']]];
                                  return cases.flatMap(([name,prices])=>['30','90','all'].map(period=>{
                                    const points=prices.map((price,i)=>({date:new Date(Date.now()-(prices.length-1-i)*86400000).toISOString().slice(0,10),price}));
                                    const currency=name==='crypto'?'USDT':saved.currency;
                                    const history={...saved.data.asset_price_histories[key],points,currency};
                                    const node=document.createElement('section');
                                    document.body.append(node);
                                    window.renderAssetPriceHistory(node,{...saved,currency,initialPeriod:period,
                                      data:{...saved.data,chart_trades:[],asset_price_histories:{[saved.instrumentId+'|'+currency]:history}}});
                                    const path=node.querySelector('.history-line').getAttribute('d');
                                    const ticks=[...node.querySelectorAll('.history-axis text')].map(n=>n.textContent);
                                    const result={name,period,path,currency,zero:ticks.includes('0'),
                                      readout:node.querySelector('output').textContent,
                                      unchanged:JSON.stringify(history.points)===JSON.stringify(points)};
                                    node.remove();return result;
                                  }));
                                }""")
                                self.assertEqual(len(edge_results),15)
                                for edge in edge_results:
                                    self.assertIn(edge['currency'],edge['readout'])
                                    self.assertEqual(edge['zero'],edge['name']=='zero',edge)
                                    self.assertTrue(edge['unchanged'],edge)
                                    self.assertNotRegex(edge['path'],r'NaN|Infinity')
                                print(f'ASSET component-edge width={width} flat/single/micro/zero/USDT all-periods=15 PASS',flush=True)
                                from miniapp.acceptance_period_chart_checks import check_period_chart_cases
                                check_period_chart_cases(self,page,chart,width)
                            self.assertFalse(errors,errors)
                        finally:
                            ctx.close()
                ctx=browser.new_context()
                try:
                    ctx.add_cookies([cookies[2]])
                    self.assertEqual(ctx.request.get(self.live_server_url+'/app/api/investments/state/').status,403)
                finally:
                    ctx.close()
            finally:
                browser.close()
        after=snapshot()
        (folder/'financial-after.json').write_text(json.dumps(after,cls=DjangoJSONEncoder,sort_keys=True),encoding='utf-8')
        self.assertEqual(before,after)
        print('ASSET financial-full-rows unchanged outsider403=true',flush=True)
