"""Component scenarios inside the authenticated synthetic PostgreSQL browser journey."""
from datetime import date, timedelta
import re
from playwright.sync_api import expect
from miniapp.acceptance_capital_scale import chart, select_period


def check_period_chart_cases(case, page, chart, width):
    # A 499-price fixture, dense buys/sells and two genuinely unpriced trades.
    # This replaces only renderer arguments, never an HTTP response or a DB row.
    result = page.evaluate("""() => {
      const saved=window.__assetArgs;
      const day=n=>new Date(Date.now()-n*86400000).toISOString().slice(0,10);
      const points=Array.from({length:499},(_,i)=>({date:day(498-i),price:String(400+i/100)}));
      const events=Array.from({length:12},(_,i)=>({id:'dense-'+i,kind:i%2?'sell':'buy',
        account_id:saved.accountId,instrument_id:saved.instrumentId,currency:saved.currency,
        trade_date:day(1+i%3),quantity:'2.2307137',price:'404.97',gross:'903.320123456789'}));
      for(let i=0;i<2;i++) events.push({...events[0],id:'unpriced-'+i,trade_date:day(500+i)});
      const key=saved.instrumentId+'|'+saved.currency;
      const history={...saved.data.asset_price_histories[key],points};
      const args={...saved,initialPeriod:'all',data:{...saved.data,chart_trades:events,
        asset_price_histories:{[key]:history}}};
      window.VydnoPeriods.periodStates.clear();
      window.renderAssetPriceHistory(document.querySelector('#assetPriceHistory'),args);
      window.__periodFixture=args;
      return {points:points.length,trades:events.length};
    }""")
    case.assertEqual(result, {'points': 499, 'trades': 14})
    if width == 390:
        import os
        from pathlib import Path
        captures = Path(os.environ['ASSET_CAPTURES'])/'period-chart'
        captures.mkdir(exist_ok=True)
        for visual_width in (320,360,375,390,414,430,768,1280):
            page.set_viewport_size({'width':visual_width,'height':844})
            chart.locator('[data-calendar]').scroll_into_view_if_needed()
            page.screenshot(path=str(captures/f'{os.environ.get("ASSET_BROWSER_ENGINE","chromium")}-{visual_width}-499.png'))
            box=chart.locator('[data-calendar]').bounding_box()
            case.assertGreaterEqual(box['x'],0)
            case.assertLessEqual(box['x']+box['width'],visual_width)
            case.assertGreaterEqual(box['height'],44)
        page.set_viewport_size({'width':width,'height':844})
    case.assertEqual(chart.locator('[data-asset-period]').count(), 6)
    seen = set()
    markers = chart.locator('[data-asset-trade]')
    for index in range(markers.count()):
        markers.nth(index).focus()
        markers.nth(index).press('Enter')
        for identity in chart.locator(':scope > .history-trades-detail [data-chart-trade-id]').evaluate_all('(nodes)=>nodes.map(n=>n.dataset.chartTradeId)'):
            seen.add(identity)
    chart.locator('.chart-unplotted-trades summary').click()
    for identity in chart.locator('.chart-unplotted-trades [data-chart-trade-id]').evaluate_all('(nodes)=>nodes.map(n=>n.dataset.chartTradeId)'):
        seen.add(identity)
    case.assertEqual(seen, {f'dense-{i}' for i in range(12)} | {'unpriced-0', 'unpriced-1'})
    tapped = set()
    # Overlapping days share a hit area. Exercise that area, then select the
    # actual date and side in the chooser, not an obscured underlying button.
    for index in range(markers.count()):
        mark = markers.nth(index)
        label = mark.get_attribute('aria-label')
        mark.evaluate('el => el.scrollIntoView({block:"center", behavior:"instant"})')
        box = mark.bounding_box()
        case.assertIsNotNone(box)
        page.touchscreen.tap(box['x'] + box['width']/2, box['y'] + box['height']/2)
        choice = chart.get_by_role('button', name=label, exact=True).and_(chart.locator('[data-chart-trade-choice]'))
        expect(choice).to_be_visible(timeout=3500)
        choice.tap(timeout=4000)
        expect(mark).to_have_attribute('aria-expanded', 'true')
        for identity in chart.locator(':scope > .history-trades-detail [data-chart-trade-id]').evaluate_all('(nodes)=>nodes.map(n=>n.dataset.chartTradeId)'):
            tapped.add(identity)
    case.assertEqual(tapped, {f'dense-{i}' for i in range(12)})
    print('ASSET dense touch + keyboard: 12 plotted and 2 unpriced trades', width, flush=True)
    # Every preset updates synchronously and clears stale details.
    for period in ('1', '7', '30', '90', '365', 'all'):
        chart.locator(f'[data-asset-period="{period}"]').click()
        case.assertEqual(chart.locator('[data-asset-period][aria-pressed=true]').get_attribute('data-asset-period'), period)
        case.assertNotIn('NaN', chart.inner_html())
    day = (date.today()-timedelta(days=2)).isoformat()
    chart.locator('[data-calendar]').click()
    calendar = page.locator('.investment-period-dialog')
    calendar.locator('[name=from]').fill(day)
    calendar.locator('[name=to]').fill(day)
    calendar.get_by_role('button', name='Застосувати').click()
    expect(chart.locator('[data-calendar]')).to_have_attribute('aria-pressed', 'true')
    case.assertEqual(chart.locator('.history-line').get_attribute('d').count('M'), 1)
    case.assertEqual(chart.locator('.history-line').get_attribute('d').count('L'), 0)
    case.assertIn(day, chart.inner_text())
    chart.locator('[data-calendar]').click()
    calendar.locator('[name=from]').fill((date.today()-timedelta(days=1)).isoformat())
    calendar.get_by_role('button', name='Застосувати').click()
    expect(calendar.locator('[role=alert]')).to_contain_text('Перевірте дати')
    calendar.get_by_role('button', name='Скасувати').click()
    case.assertIn(day, chart.inner_text())
    # Return/reopen retains the same custom range, no localStorage portfolio cache.
    page.evaluate("""() => window.renderAssetPriceHistory(document.querySelector('#assetPriceHistory'),window.__periodFixture)""")
    expect(chart.locator('[data-calendar]')).to_have_attribute('aria-pressed', 'true')
    case.assertIn(day, chart.inner_text())
    chart.locator('[data-calendar]').click()
    calendar.get_by_role('button', name='Скинути').click()
    expect(chart.locator('[data-asset-period="all"]')).to_have_attribute('aria-pressed', 'true')
    # Empty interval keeps its trades available and does not invent observations.
    page.evaluate("""() => {
      const args=window.__periodFixture,key=args.instrumentId+'|'+args.currency;
      args.data.asset_price_histories[key].points=[];
      window.renderAssetPriceHistory(document.querySelector('#assetPriceHistory'),args);
    }""")
    expect(chart.get_by_role('status')).to_contain_text('За цей період немає котирувань')
    case.assertEqual(chart.locator('svg').count(), 0)
    chart.locator('.chart-unplotted-trades summary').click()
    case.assertEqual(chart.locator('[data-chart-trade-id]').count(), 14)
    page.locator('#invClose').click()
    page.locator('[data-inv-nav="dashboard"]').click()
    dashboard=page.locator('#mobileHistory')
    case.assertEqual(dashboard.locator('[data-history-period]').count(),6)
    for period in ('1','7','30','90','365','all'):
        dashboard.locator(f'[data-history-period="{period}"]').click()
        expect(dashboard.locator(f'[data-history-period="{period}"]')).to_have_attribute('aria-pressed','true')
    dashboard.locator('[data-calendar]').click()
    calendar=page.locator('.investment-period-dialog')
    calendar.locator('[name=from]').fill(day)
    calendar.locator('[name=to]').fill(day)
    calendar.get_by_role('button',name='Застосувати').click()
    expect(page.locator('#mobileHistory [data-calendar]')).to_have_attribute('aria-pressed','true')
    case.assertIn(day,page.locator('#mobileHistory').inner_text())
    # Both endpoints have dated marks. Today's 97.5 mark must not replace 98.
    today = date.fromisoformat(page.evaluate('window.VydnoPeriods.today()'))
    dashboard.locator('[data-calendar]').click()
    calendar.locator('[name=from]').fill((today-timedelta(days=19)).isoformat())
    calendar.locator('[name=to]').fill((today-timedelta(days=1)).isoformat())
    calendar.get_by_role('button', name='Застосувати').click()
    pnl = page.locator('.dashboard-pnl')
    expect(pnl).to_contain_text('за період')
    expect(pnl).to_have_attribute('data-pnl-value', re.compile(r'^-15(?:\.0+)?$'))
    dashboard.locator('[data-history-period="all"]').click()
    expect(pnl).not_to_contain_text('за період')
    expect(dashboard.locator('.dashboard-period-dates')).to_have_count(0)
    case.assertEqual(dashboard.locator('.history-periods [aria-pressed=true]').count(), 1,
                     'Only the selected dashboard preset may stay pressed after custom dates')
    expect(dashboard.locator('[data-calendar]')).to_have_attribute('aria-pressed', 'false')
    page.locator('[data-inv-nav="operations"]').click()
    operations=page.locator('#invOperations')
    case.assertEqual(operations.locator('[data-operation-period]').count(),6)
    def check_presets(panel):
        for preset in ('1','7','30','90','365','all'):
            control = panel.locator(f'[data-operation-period="{preset}"]')
            control.click()
            expect(control).to_have_attribute('aria-pressed','true')
            case.assertEqual(panel.locator('[data-operation-period][aria-pressed=true]').count(), 1)
    check_presets(operations)
    operations.locator('[data-calendar]').click()
    calendar=page.locator('.investment-period-dialog')
    calendar.locator('[name=from]').fill(day)
    calendar.locator('[name=to]').fill(day)
    calendar.get_by_role('button',name='Застосувати').click()
    expect(operations.locator('[data-calendar]')).to_have_attribute('aria-pressed','true')
    # Empty selected day must not show adjacent journal entries.
    case.assertEqual(operations.locator('[data-event]').count(),0)
    operations.locator('[data-calendar]').click()
    calendar.get_by_role('button',name='Скинути').click()
    expect(operations.locator('[data-operation-period="all"]')).to_have_attribute('aria-pressed','true')
    expect(operations.locator('[data-event]')).to_have_count(10)
    page.locator('#invOpenFunding').click()
    case.assertEqual(page.locator('#invFunding [data-operation-period]').count(),6)
    check_presets(page.locator('#invFunding'))
    print(f'ASSET T08/T09 width={width} periods=6 custom/inclusive/reverse/cancel/reset/reopen dashboard/journal/funding 499/dense14/missing2/empty PASS', flush=True)


def check_capital_period_chart_cases(case,page,width):
    root=page.locator('vydno-capital')
    # Supplemental renderer fixtures, explicitly not provider data. Retain every
    # old flat/single/micro/zero/USDT condition against the active renderer.
    results=page.evaluate('''() => {
      const saved=window.__capitalMount, args=saved.args;
      window.__capitalSaved=saved;
      const day=n=>new Date(Date.now()-n*86400000).toISOString().slice(0,10);
      const cases=[['flat',['100','100']],['single',['100']],['micro',['0.00000001','0.00000000975']],['zero',['0']],['crypto',['100','97.5']]];
      const results=cases.flatMap(([name,prices])=>['30','90','all'].map(period=>{
        const currency=name==='crypto'?'USDT':args.currency;
        const points=prices.map((price,i)=>({date:day(prices.length-1-i),price}));
        const history={status:'available',currency,points};
        const node=document.createElement('div');node.style.cssText='width:800px;height:200px;position:relative';document.body.append(node);
        const clean=CapitalChart.mount(node,{...args,period,currency,data:{...args.data,chart_trades:[],asset_price_histories:{[args.instrumentId+'|'+currency]:history}}});
        node.dispatchEvent(new KeyboardEvent('keydown',{key:'End',bubbles:true}));
        const rows=CapitalChart.points({...args,period,currency,data:{...args.data,asset_price_histories:{[args.instrumentId+'|'+currency]:history}}});
        const r={name,period,currency,readout:node.querySelector('.tip').textContent,rows,points,
          labels:[...node.querySelectorAll('text')].map(n=>n.textContent),paths:[...node.querySelectorAll('path')].map(n=>n.getAttribute('d'))};
        clean();node.remove();return r;
      }));
      window.__capitalMount=saved;return results;
    }''')
    case.assertEqual(len(results),15)
    for edge in results:
        # Independent cases continue after a genuine failure; unittest still
        # marks the entire acceptance RED. Never skip subsequent graph checks.
        with case.subTest(capital_edge=edge['name'],period=edge['period']):
            case.assertIn(edge['currency'],edge['readout'])
            case.assertEqual([r['value'] for r in edge['rows']],[p['price'] for p in edge['points']])
            case.assertNotRegex(' '.join(edge['paths']),r'NaN|Infinity')
            if edge['name']=='micro':
                case.assertIn('0,00000000975',edge['readout'])
                case.assertTrue(any('0,00000001' in label for label in edge['labels']))
            case.assertEqual(any(re.match(r'^0(?:[,.]00)? '+edge['currency']+r'$',s.replace('\u00a0',' ')) for s in edge['labels']),edge['name']=='zero',edge)
    print(f'ASSET CAPITAL component-edge width={width} flat/single/micro/zero/USDT cases=15 CHECKED (subtests decide status)',flush=True)
    # 499 real source samples, twelve clustered trades and two without quotes.
    fixture=page.evaluate('''() => {
      const {node,args}=__capitalSaved, day=n=>new Date(Date.now()-n*86400000).toISOString().slice(0,10);
      const points=Array.from({length:499},(_,i)=>({date:day(498-i),price:String(400+i/100)}));
      const trades=Array.from({length:14},(_,i)=>({id:'dense-'+i,kind:i%2?'sell':'buy',account_id:args.accountId,instrument_id:args.instrumentId,currency:args.currency,trade_date:day(i<12?1+i%3:500+i),quantity:'2.2307137',price:'404.97',gross:'903.320123456789'}));
      window.__capitalSeen=[];
      CapitalChart.mount(node,{...args,period:'all',data:{...args.data,chart_trades:trades,asset_price_histories:{[args.instrumentId+'|'+args.currency]:{status:'available',currency:args.currency,points}}},onEvent:id=>__capitalSeen.push(id)});
      return {samples:CapitalChart.points(__capitalMount.args).length,trades:trades.length};
    }''')
    case.assertEqual(fixture,{'samples':499,'trades':14})
    node=chart(page)
    markers=node.locator('g[role=button]')
    case.assertGreater(markers.count(),0)
    markers.first.focus()
    markers.first.press('Enter')
    expect(node.locator('details')).to_have_attribute('open','')
    buttons=node.locator('details button')
    case.assertEqual(buttons.count(),14)
    case.assertEqual(buttons.filter(has_text='Без котирування').count(),2)
    for i in range(14):
        buttons.nth(i).focus()
        buttons.nth(i).press('Enter')
    case.assertEqual(set(page.evaluate('__capitalSeen')),{f'dense-{i}' for i in range(14)})
    page.evaluate('__capitalSeen=[]')
    for i in range(14):
        buttons.nth(i).tap()
    case.assertEqual(set(page.evaluate('__capitalSeen')),{f'dense-{i}' for i in range(14)})
    # Zero points keeps every operation reachable without inventing a curve.
    page.evaluate('''() => {const {node,args}=__capitalMount;CapitalChart.mount(node,{...args,data:{...args.data,asset_price_histories:{}}});}''')
    expect(node).to_contain_text('За цей період немає котирувань')
    case.assertEqual(node.locator('path[stroke-width="2.45"]').count(),0)
    case.assertEqual(node.locator('details button').count(),14)
    page.evaluate('CapitalChart.mount(__capitalSaved.node,__capitalSaved.args)')
    print(f'ASSET CAPITAL dense touch+keyboard 499 samples, 12 plotted + 2 unpriced, empty width={width} PASS',flush=True)
    # Real CAPITAL controls and calendar, not hidden legacy controls.
    for period in ('1','7','30','90','365','all'):
        select_period(page,'asset',period)
    day=(date.today()-timedelta(days=2)).isoformat()
    def calendar(key,start,end):
        root.locator(f'[data-a="calendar:{key}"]').first.click()
        root.locator('#start').fill(start)
        root.locator('#end').fill(end)
        root.locator(f'[data-a="dates:{key}"]').click()
    calendar('asset',day,day)
    paths=chart(page).locator('path[stroke-width="2.45"]')
    case.assertEqual(paths.count(),0) # source fixture has no quote on this day
    expect(chart(page)).to_contain_text('За цей період немає котирувань')
    root.locator('[data-a="calendar:asset"]').first.click()
    root.locator('#start').fill((date.today()-timedelta(days=1)).isoformat())
    root.locator('[data-a="dates:asset"]').click()
    expect(root.locator('#err')).not_to_be_empty()
    root.get_by_role('button',name='Скасувати',exact=True).click()
    expect(root.locator('[data-a="calendar:asset"]').first).to_have_class(re.compile(r'\bon\b'))
    root.locator('[data-a="calendar:asset"]').first.click()
    root.locator('[data-a="clearRange:asset"]').click()
    select_period(page,'asset','all')
    root.locator('[data-a="close"]').click()
    for period in ('1','7','30','90','365','all'):
        select_period(page,'home',period)
    today=date.today()
    calendar('home',(today-timedelta(days=19)).isoformat(),(today-timedelta(days=1)).isoformat())
    with case.subTest(capital_custom_pnl=True):
        expect(root.locator('.hero .delta .amount')).to_contain_text('15,00')
        expect(root.locator('.hero .delta .amount')).to_have_class(re.compile(r'\bdown\b'))
        expect(root.locator('.hero .delta')).to_contain_text('за період')
    select_period(page,'home','all')
    expect(root.locator('.hero .delta')).not_to_contain_text('за період')
    root.locator('[data-a="page:ops"]:visible').click()
    for index in range(6):
        control=root.locator(f'[data-a="range:ops:{index}"]')
        control.click()
        expect(control).to_have_class(re.compile(r'\bon\b'))
    calendar('ops',day,day)
    expect(root.locator('[data-a^="focusop:"]')).to_have_count(0)
    root.locator('[data-a="calendar:ops"]').first.click()
    root.locator('[data-a="clearRange:ops"]').click()
    expect(root.locator('[data-a^="focusop:"]')).to_have_count(10)
    root.locator('[data-a="page:wallet"]:visible').click()
    root.locator('[data-a="broker"]:visible').first.click()
    root.locator('[data-a="funding"]').click()
    # Funding had all six presets before migration. Do not silently drop it.
    case.assertEqual(root.locator('#modal .ranges button[data-a^="range:"]').count(),6,
                     'CAPITAL funding lost six period controls')
    for index in range(6):
        preset=root.locator(f'#modal [data-a="range:funding:{index}"]')
        preset.click()
        expect(preset).to_have_attribute('aria-pressed','true')
        expect(root.locator('#modal .ranges [aria-pressed=true]')).to_have_count(1)
    calendar('funding',day,day)
    expect(root.locator('#modal [data-a="calendar:funding"]').first).to_have_attribute('aria-pressed','true')
    root.locator('#modal [data-a="calendar:funding"]').first.click()
    root.locator('[data-a="clearRange:funding"]').click()
    expect(root.locator('#modal [data-a="range:funding:5"]')).to_have_attribute('aria-pressed','true')
    print(f'ASSET CAPITAL T08/T09 width={width} PASS',flush=True)
