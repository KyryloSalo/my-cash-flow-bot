"""CAPITAL adapter for the unchanged, synthetic PostgreSQL scale journeys.

Only baseline contexts disable CAPITAL presentation. Candidate contexts use the
visible Shadow DOM. Instrumentation observes mount arguments; it never replaces
HTTP responses, financial state, points, projection, or rendering.
"""
import json
import re
from decimal import Decimal, ROUND_HALF_UP
from playwright.sync_api import expect

INSTRUMENT = """Object.defineProperty(window,'CapitalChart',{
 configurable:true,get(){return this.__capitalAPI},set(api){
 const mount=api.mount.bind(api);api.mount=(node,args)=>{
 window.__capitalMount={node,args};return mount(node,args)};this.__capitalAPI=api;
 }});"""


def instrument(page):
    page.add_init_script(INSTRUMENT)


def chart(page):
    return page.locator('vydno-capital .chart').filter(visible=True).last


def select_period(page, key, period):
    index = ('1', '7', '30', '90', '365', 'all').index(period)
    control = page.locator(f'vydno-capital [data-a="range:{key}:{index}"]')
    control.click()
    expect(control).to_have_class(re.compile(r'\bon\b'))
    expect(chart(page)).to_be_visible()


def measured(page):
    # Paths are read from the real SVG, independently of project().
    return page.evaluate(r"""() => {
      const {node,args}=window.__capitalMount;
      const rows=CapitalChart.points(args), range=args.period==='custom'?CapitalMetrics.periodBounds(args.period,args.data.portfolio_history?.end || VydnoPeriods.today(),args.custom):undefined;
      const h=args.data.asset_price_histories?.[args.instrumentId+'|'+args.currency];
      const plot=node.querySelector('.trade-plot');
      const g=CapitalChart.project(rows,plot.clientWidth,plot.clientHeight,h?.max_gap_days||4,range,!args.instrumentId);
      const paths=[...node.querySelectorAll('path[stroke-width="2.45"]')].map(p=>p.getAttribute('d'));
      const ys=paths.flatMap(d=>[...d.matchAll(/[ML]\s*[-\d.]+[, ]+([-\d.]+)/g)].map(m=>Number(m[1])));
      const bounds=node.getBoundingClientRect();
      return {rows,paths,ratio:ys.length?(Math.max(...ys)-Math.min(...ys))/(args.instrumentId?g.height-24:g.height):0,
        pane:g.height,zero:g.y(0),samples:g.samples,
        markerCounts:[...node.querySelectorAll('g[role=button]')].map(n=>Number(n.getAttribute('aria-label').match(/^Угоди: (\d+)/)[1])),
        tradeLabels:[...node.querySelectorAll('details button')].map(n=>n.textContent),
        box:{x:bounds.x,width:bounds.width},width:innerWidth};
    }""")


def svg_coordinate(value):
    # SVG uses JS toFixed(2), not Python's ties-to-even formatting. Use the
    # exact binary input so values just below a tie still round down.
    return str(Decimal.from_float(value).quantize(Decimal('0.01'), rounding=ROUND_HALF_UP))


def verify_geometry(case, actual):
    case.assertGreater(actual['pane'], 40)
    case.assertGreaterEqual(actual['box']['x'], 0)
    case.assertLessEqual(actual['box']['x'] + actual['box']['width'], actual['width'] + .1)
    # Every real SVG coordinate must agree with the observed source projection.
    expected = []
    current = []
    previous = None
    for sample in actual['samples']:
        if sample['y'] is None:
            if current:
                expected.append(current)
            current, previous = [], None
            continue
        if previous and (sample.get('breakBefore') or
                         __import__('datetime').datetime.fromisoformat(sample['date']) -
                         __import__('datetime').datetime.fromisoformat(previous['date']) > __import__('datetime').timedelta(days=4)):
            if current:
                expected.append(current)
            current = []
        current.append(sample)
        previous = sample
    if current:
        expected.append(current)
    paths = []
    for run in expected:
        if len(run) > 1:
            paths.append(' '.join(f'{"M" if i == 0 else "L"}{svg_coordinate(p["x"])} {svg_coordinate(p["y"])}'
                                  for i, p in enumerate(run)))
    case.assertEqual(actual['paths'], paths)
    for path in actual['paths']:
        case.assertNotRegex(path, r'NaN|Infinity')


def absolute_period(case, page, period, data, values, folder, engine, width, reports):
    select_period(page, 'home', period)
    node = chart(page)
    points = data['portfolio_intraday' if period == '1' else 'portfolio_history']['points']
    actual = measured(page)
    expected = [{'date':p.get('time',p.get('date')), 'value':p.get('account_valuations',p.get('positions'))[0]['market_value_usd']} for p in points]
    case.assertEqual(actual['rows'], expected)
    case.assertEqual([p['value'] for p in expected], [None if v is None else str(v) for v in values])
    verify_geometry(case, actual)
    case.assertLess(actual['ratio'], .05)
    case.assertTrue(0 <= actual['zero'] <= actual['pane'])
    case.assertEqual(sum(actual['markerCounts']), 0 if period == '1' else 10)
    case.assertEqual(len(actual['tradeLabels']), 0 if period == '1' else 10)
    if period != '1':
        for day in {e['trade_date'][:10] for e in data['events']}:
            case.assertEqual(sum(day in label for label in actual['tradeLabels']),
                             sum(e['trade_date'][:10]==day for e in data['events']))
    node.focus()
    node.press('End')
    expect(node.locator('.tip')).to_contain_text('118')
    expect(node.locator('.tip')).to_contain_text('USD')
    node.press('Home')
    node.press('ArrowRight')
    node.press('ArrowRight')
    expect(node.locator('.tip')).to_contain_text('Немає оцінки')
    node.press('Escape')
    if period == '7':
        page.screenshot(path=str(folder/f'{engine}-{width}-synthetic-after.png'), animations='disabled')
    actual.update(engine=engine,width=width,period=period,baseline=False)
    reports.append(actual)
    (folder/'measurements.json').write_text(json.dumps(reports,indent=2),encoding='utf-8')
    print(f'ABSOLUTE {engine}-{width} period={period} baseline=False ratio={actual["ratio"]:.6f} CAPITAL PASS',flush=True)


def asset_periods(case, page, data, points, start, folder, engine, width, reports):
    diagnostics=folder/'capital-diagnostics'
    diagnostics.mkdir(exist_ok=True)
    page.locator('vydno-capital [data-a^="asset:"]').first.click()
    node = chart(page)
    expect(node).to_be_visible()
    # Visible money is checked using CAPITAL's approved currency typography.
    panel=page.locator('vydno-capital #modal')
    expect(panel.locator('.number').first).to_contain_text('97,50')
    expect(panel.locator('.down').filter(has_text=re.compile('−\\$2,50'))).not_to_have_count(0)
    for period in ('30','90','all'):
        select_period(page,'asset',period)
        actual=measured(page)
        case.assertEqual(actual['rows'],[{'date':p['date'],'value':p['price']} for p in points])
        verify_geometry(case,actual)
        case.assertGreater(actual['ratio'],.5)
        case.assertEqual(len(actual['paths']),2)
        case.assertEqual(sum(p.count('L') for p in actual['paths']),2)
        case.assertEqual(sum(actual['markerCounts']),1)
        case.assertEqual(len(actual['tradeLabels']),1)
        selected=page.evaluate('({instrument:__capitalMount.args.instrumentId,account:__capitalMount.args.accountId})')
        matching=[e for e in data['events'] if e.get('instrument_id')==selected['instrument'] and e.get('account_id')==selected['account'] and e['kind']=='buy']
        case.assertEqual(len(matching),1)
        case.assertIn(matching[0]['trade_date'][:10],actual['tradeLabels'][0])
        for key,value in [('Home','100,00'),('ArrowRight','99,50'),('ArrowRight','98,00'),('End','97,50')]:
            node.focus()
            node.press(key)
            expect(node.locator('.tip')).to_contain_text(value)
            expect(node.locator('.tip')).to_contain_text('USD')
        node.press('Home')
        expect(node.locator('.tip')).to_contain_text(start.isoformat())
        node.press('End')
        expect(node.locator('.tip')).to_contain_text(points[-1]['date'])
        # Tap the actual chart, not an auxiliary test-only control.
        node.scroll_into_view_if_needed()
        node.evaluate("n=>{window.__scaleTouch=[];for(const type of ['pointerdown','pointerleave'])n.addEventListener(type,e=>__scaleTouch.push({type,pointerType:e.pointerType}),{once:true})}")
        box=node.bounding_box()
        page.touchscreen.tap(box['x']+box['width']*.5,box['y']+box['height']*.5)
        print('ASSET CAPITAL touch='+json.dumps(page.evaluate("({events:__scaleTouch,tip:__capitalMount.node.querySelector('.tip').textContent,display:__capitalMount.node.querySelector('.tip').style.display})")),flush=True)
        page.screenshot(path=str(diagnostics/f'{engine}-{width}-touch.png'),animations='disabled')
        expect(node.locator('.tip')).to_be_visible()
        page.screenshot(path=str(folder/f'{engine}-{width}-{period}-after.png'),animations='disabled')
        actual.update(engine=engine,width=width,period=period,baseline=False)
        reports.append(actual)
        (folder/'measurements.json').write_text(json.dumps(reports,indent=2),encoding='utf-8')
        print(f'ASSET engine={engine} width={width} period={period} baseline=False ratio={actual["ratio"]:.6f} CAPITAL PASS',flush=True)
    # Preserve the missing-interval assertion: a gap must not report a nearby
    # price as an observed value. This is deliberately strict, not xfailed.
    box=node.bounding_box()
    page.touchscreen.tap(box['x']+box['width']*.5,box['y']+box['height']*.5)
    print('ASSET CAPITAL missing-interval actual='+json.dumps(node.locator('.tip').inner_text(),ensure_ascii=True),flush=True)
    page.screenshot(path=str(diagnostics/f'{engine}-{width}-missing-interval.png'),animations='disabled')
    expect(node.locator('.tip')).to_contain_text('недоступна')
    from miniapp.acceptance_period_chart_checks import check_capital_period_chart_cases
    check_capital_period_chart_cases(case,page,width)
