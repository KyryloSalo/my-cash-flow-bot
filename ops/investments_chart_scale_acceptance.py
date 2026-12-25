"""Offline real-vendor mobile chart acceptance; no providers, auth or financial writes."""
from __future__ import annotations

import json
from pathlib import Path
from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[1]
STATIC = ROOT / 'admin_service/miniapp/static/miniapp'


def main():
    mobile = (STATIC / 'vydno-mobile.js').read_text(encoding='utf-8')
    # Execute the shipped markup generator, not a separately maintained HTML clone.
    start = mobile.index('  const PERIODS =')
    markup = mobile[start:mobile.index('  function periodBounds(', start)]
    markup += mobile[mobile.index('  function periodControls('):mobile.index('  function bindCalendar(')]
    markup += mobile[mobile.index('  function chart() {'):mobile.index('  const dashboard =')]
    failures = []
    with sync_playwright() as pw:
        for engine in ('chromium', 'webkit'):
            browser = getattr(pw, engine).launch(headless=True)
            try:
                page = browser.new_page(viewport={'width': 390, 'height': 844}, locale='uk-UA')
                errors = []
                page.on('pageerror', lambda error: errors.append(str(error)))
                page.route('**/*', lambda route: route.abort())
                page.set_content('<main id="investmentsApp"></main>')
                page.add_style_tag(path=str(STATIC / 'vydno-folio.css'))
                isolation = page.evaluate("""code => {
                  const historyPeriod='all';
                  const render = canary => eval(code+';chart()');
                  const main = document.querySelector('main');
                  const labels = () => Array.from(main.querySelectorAll('[data-history-period]'), b => b.textContent);
                  main.innerHTML = render(false);
                  if (main.querySelector('[data-calendar], [data-history-period="365"]'))
                    throw new Error('Private periods leaked into the legacy chart');
                  const legacy = labels();
                  main.innerHTML = render(true);
                  const buttons = Array.from(main.querySelectorAll('[data-history-period]'));
                  if (!main.querySelector('[data-calendar]') || buttons.map(b => b.dataset.historyPeriod).join() !== '1,7,30,90,365,all')
                    throw new Error('Incomplete investment period chooser');
                  return {legacy, demo: labels()};
                }""", markup)
                # The shared dock is a sibling of the investment screen, not its child.
                isolation['dock'] = page.evaluate("""() => {
                  const body = document.body, main = document.querySelector('main');
                  const slot = document.createElement('div'), dock = document.createElement('nav');
                  dock.className = 'bottom-nav';
                  dock.innerHTML = '<button class="nav-btn" data-inv-nav="portfolio"><span>Портфель</span></button>' +
                    '<button class="nav-btn"><span>Фінанси</span></button>';
                  const switcher = document.createElement('div');
                  switcher.className = 'mode-switch';
                  main.before(slot); slot.append(main); body.append(switcher, dock);
                  body.classList.add('calm-fintech-v2');
                  const styles = () => Array.from(dock.querySelectorAll('span'), el => getComputedStyle(el).whiteSpace);
                  main.classList.add('is-active');
                  const legacy = styles();
                  slot.setAttribute('data-investments-demo', '');
                  const active = styles();
                  main.classList.remove('is-active');
                  const inactive = styles();
                  slot.replaceWith(main); switcher.remove(); dock.remove(); body.classList.remove('calm-fintech-v2');
                  return {legacy, active, inactive};
                }""")
                print('PERIOD_ISOLATION', engine, isolation, flush=True)
                assert isolation == {
                    'legacy': ['1 д.', '1 тиж.', '1 міс.', '3 міс.', 'Увесь час'],
                    'demo': ['1Д', '1Т', '1М', '3М', '1Р', 'Увесь час'],
                    'dock': {'legacy': ['normal', 'normal'], 'active': ['nowrap', 'normal'],
                             'inactive': ['normal', 'normal']},
                }, isolation
                page.add_script_tag(path=str(STATIC / 'vendor/lightweight-charts/lightweight-charts-5.3.0.js'))
                # Observe actual public APIs while forwarding every call to the real vendor.
                page.evaluate("""() => {
                  const create=LightweightCharts.createChart;
                  window.LightweightCharts={...LightweightCharts,createChart:(...args)=>{
                    const chart=create(...args);window.chartProbe={chart,series:[],data:[]};
                    const add=chart.addSeries.bind(chart);
                    chart.addSeries=(...args)=>{const s=add(...args);chartProbe.series.push(s);
                      const set=s.setData.bind(s);s.setData=rows=>{chartProbe.data.push(rows);return set(rows)};return s;};
                    return chart;
                  }};
                }""")
                page.add_script_tag(path=str(STATIC / 'portfolio-area.js'))
                page.evaluate("window.area=createVydnoPortfolioArea(document.querySelector('#mobileHistory'))")
                cases = [('decline', [100, 85]), ('six-digit', [140000, 119000]),
                         ('flat', [100, 100]), ('zero', [0, 0]),
                         ('mixed', [-20, 100]), ('negative', [-100, -85]), ('tiny', [.001, .00085])]
                for name, values in cases:
                    page.evaluate("""values => {
                      window.chartProbe && (chartProbe.series=[],chartProbe.data=[]);
                      window.fixture=values.map((value,i)=>({date:`2026-01-0${i+1}`,value}));
                      area.update(fixture,(v,c)=>`${v} ${c}`,[],()=>'',{period:'all'});
                    }""", values)
                    page.evaluate('() => new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(resolve)))')
                    result = page.evaluate("""values => {
                      const {chart,series,data}=chartProbe,s=series[0];
                      const height=chart.paneSize(0).height;
                      const coords=values.map(v=>s.priceToCoordinate(v));
                      const zero=s.priceToCoordinate(0);
                      const caption=document.querySelector('.portfolio-area-scale-note');
                      return {height,coords,zero,ratio:Math.abs(coords[1]-coords[0])/height,
                        heading:document.querySelector('.portfolio-area-heading')?.textContent || '',
                        caption:caption?.textContent || '',axis:chart.priceScale('right').options().visible,
                        axisWidth:chart.priceScale('right').width(),
                        axisLabels:s.priceFormatter().formatTickmarks([0,40000,80000,120000,160000]),
                        data,overflow:document.documentElement.scrollWidth>390};
                    }""", values)
                    print(json.dumps({'engine': engine, 'width': 390, 'case': name, **result}, ensure_ascii=True), flush=True)
                    try:
                        assert result['height'] > 100 and not result['overflow'], result
                        assert all(v is not None and 0 <= v <= result['height'] for v in result['coords']), result
                        assert result['zero'] is not None and 0 <= result['zero'] <= result['height'], result
                        assert result['axis'], 'all-time value axis must be visible'
                        assert 'USD' in result['heading'] and 'поповнен' in result['caption'].lower(), result
                        assert result['data'][0] == [{'time': 1767225600, 'value': values[0]}, {'time': 1767312000, 'value': values[1]}], result
                        if name in ('decline','six-digit'):
                            assert .10 < result['ratio'] < .25, f'15% fall exaggerated: {result["ratio"]:.4f}'
                        if name == 'six-digit':
                            labels = [label.replace('\u00a0', ' ').replace('\u202f', ' ') for label in result['axisLabels']]
                            assert labels == ['0', '40 000', '80 000', '120 000', '160 000'], labels
                            assert result['axisWidth'] < 65, result['axisWidth']
                    except AssertionError as error:
                        failures.append(f'{engine}/{name}: {error}')
                # Short periods retain their real timestamps, but their Y scale
                # represents absolute USD value just like all-time history.
                for period in ('1', '7', '30', '90', '365', 'all'):
                    page.evaluate("""period => {
                      chartProbe.series=[];chartProbe.data=[];
                      const dates=period==='1' ? ['2026-01-01T10:00:00Z','2026-01-01T10:05:00Z'] : ['2026-01-01','2026-01-02'];
                      area.update(dates.map((date,i)=>({date,value:[100,100.5][i]})),
                        (v,c)=>`${v} ${c}`,[],()=>'',{period});
                    }""", period)
                    page.evaluate('() => new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(resolve)))')
                    zoom = page.evaluate("""() => {
                      const {chart,series}=chartProbe,s=series[0],height=chart.paneSize(0).height;
                      return {ratio:Math.abs(s.priceToCoordinate(100.5)-s.priceToCoordinate(100))/height,
                        zero:s.priceToCoordinate(0),height,
                        axis:chart.priceScale('right').options().visible,timeVisible:chart.timeScale().options().timeVisible};
                    }""")
                    assert zoom['axis'] and zoom['timeVisible'] == (period == '1'), zoom
                    assert zoom['zero'] is not None and 0 <= zoom['zero'] <= zoom['height'], zoom
                    assert 0 < zoom['ratio'] < .01, zoom
                    print(json.dumps({'engine': engine, 'width': 390, 'period': period, **zoom}), flush=True)
                # The user's one-week screenshot has ~121k -> 118k. A tight
                # autoscale makes this ~2.5% move look like almost a full crash.
                # Every period plots absolute USD value, so zero belongs in
                # scale metadata, never among the observed data samples.
                for period in ('7', '30', '90', '365', '1', 'all'):
                    page.evaluate("""period => {
                      chartProbe.series=[];chartProbe.data=[];
                      const dates=period==='1' ? ['2026-01-01T10:00:00Z','2026-01-01T10:05:00Z'] : ['2026-01-01','2026-01-02'];
                      area.update(dates.map((date,i)=>({date,value:[121000,118000][i]})),
                        (v,c)=>`${v} ${c}`,[],()=>'',{period});
                    }""", period)
                    page.evaluate('() => new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(resolve)))')
                    honest = page.evaluate("""() => {
                      const {chart,series,data}=chartProbe,s=series[0],height=chart.paneSize(0).height;
                      const upper=s.priceToCoordinate(121000),lower=s.priceToCoordinate(118000),zero=s.priceToCoordinate(0);
                      return {height,zero,ratio:Math.abs(upper-lower)/height,
                        values:data.flat().filter(p=>Object.hasOwn(p,'value')).map(p=>p.value),
                        timeVisible:chart.timeScale().options().timeVisible,
                        axisWidth:chart.priceScale('right').width()};
                    }""")
                    print(json.dumps({'engine':engine,'period':period,'user_scale_repro':honest}),flush=True)
                    assert honest['values']==[121000,118000],honest
                    assert honest['zero'] is not None and 0 <= honest['zero'] <= honest['height'],honest
                    assert 0 < honest['ratio'] < .05 and honest['axisWidth'] < 65,honest
                    assert honest['timeVisible'] == (period == '1'),honest
                # Unknown values and explicit breaks stay separate real vendor series;
                # zero is only scale metadata, never a fabricated data observation.
                page.evaluate("""() => {
                  chartProbe.series=[];chartProbe.data=[];
                  area.update([{date:'2026-01-01',value:100},{date:'2026-01-02',value:null},
                    {date:'2026-01-03',value:85},{date:'2026-01-04',value:90,breakBefore:true}],
                    (v,c)=>`${v} ${c}`,[{trade_date:'2026-01-02',kind:'buy'}],()=>'',{period:'all'});
                }""")
                page.evaluate('() => new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(resolve)))')
                gaps = page.evaluate("""() => ({data:chartProbe.data,
                  zero:chartProbe.series.map(s=>s.priceToCoordinate(0)),
                  markers:document.querySelectorAll('.portfolio-trade-marker').length,
                  heading:document.querySelector('.portfolio-area-heading')?.textContent || '',
                  note:document.querySelector('.portfolio-area-scale-note')?.textContent || '',
                  legend:document.querySelector('.portfolio-area-legend')?.textContent || '',
                  legendVisible:!!document.querySelector('.portfolio-area-legend')?.getClientRects().length,
                  frameHeight:document.querySelector('.portfolio-area-frame').getBoundingClientRect().height})""")
                assert len(gaps['data']) == 3 and gaps['markers'] == 1, gaps
                assert sum('value' in p for run in gaps['data'] for p in run) == 3, gaps
                assert gaps['data'][0][1] == {'time': 1767312000}, gaps
                assert max(gaps['zero']) - min(gaps['zero']) < .01, gaps
                assert 'Вартість у часі' in gaps['heading'] and 'USD' in gaps['heading'], gaps
                assert 'Поповнення' in gaps['note'] and 'P&L' in gaps['note'], gaps
                assert gaps['legendVisible'] and 'Купівля' in gaps['legend'] and 'Продаж' in gaps['legend'], gaps
                assert gaps['frameHeight'] <= 180, gaps
                page.locator('.portfolio-area-scrub').focus()
                page.keyboard.press('Home')
                assert '100 USD' in page.locator('output strong').inner_text()
                page.keyboard.press('ArrowRight')
                assert 'Оцінка недоступна' in page.locator('output strong').inner_text()
                print(json.dumps({'engine': engine, 'width': 390, 'gaps': True, 'trade_timeline': True, 'original_readout': True}), flush=True)
                page.set_viewport_size({'width': 320, 'height': 700})
                page.evaluate("""() => {
                  chartProbe.series=[];chartProbe.data=[];
                  area.update([{date:'2026-01-01',value:140000},{date:'2026-01-02',value:119000}],
                    (v,c)=>`${v} ${c}`,[{trade_date:'2026-01-02',kind:'buy'}],()=>'',{period:'all'});
                }""")
                page.evaluate('() => new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(resolve)))')
                narrow = page.evaluate("""() => {
                  const chart=chartProbe.chart, series=chartProbe.series[0];
                  const heading=document.querySelector('.portfolio-area-heading').getBoundingClientRect();
                  const note=document.querySelector('.portfolio-area-scale-note').getBoundingClientRect();
                  return {width:document.documentElement.scrollWidth,axisWidth:chart.priceScale('right').width(),
                    frameHeight:document.querySelector('.portfolio-area-frame').getBoundingClientRect().height,
                    headingRight:heading.right,noteRight:note.right,
                    legendVisible:!!document.querySelector('.portfolio-area-legend').getClientRects().length,
                    ratio:Math.abs(series.priceToCoordinate(119000)-series.priceToCoordinate(140000))/chart.paneSize(0).height};
                }""")
                assert narrow['width'] <= 320 and narrow['axisWidth'] < 65, narrow
                assert narrow['headingRight'] <= 320 and narrow['noteRight'] <= 320, narrow
                assert narrow['frameHeight'] <= 180 and narrow['legendVisible'], narrow
                assert .10 < narrow['ratio'] < .25, narrow
                page.evaluate("""() => area.update([{date:'2026-01-01',value:140000},{date:'2026-01-02',value:119000}],
                    (v,c)=>`${v} ${c}`,[],()=>'',{period:'all'})""")
                page.evaluate('() => new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(resolve)))')
                assert page.locator('.portfolio-area-legend').is_hidden(), 'No trade ticks must mean no legend'
                print(json.dumps({'engine':engine,'width':320,**narrow,'legend_hidden_when_no_trades':True}),flush=True)
                for period in ('7', '30', '90', '365', '1', 'all'):
                    page.evaluate("""period => {
                      chartProbe.series=[];chartProbe.data=[];
                      const dates=period==='1' ? ['2026-01-01T10:00:00Z','2026-01-01T10:05:00Z'] : ['2026-01-01','2026-01-02'];
                      area.update(dates.map((date,i)=>({date,value:[121000,118000][i]})),
                        (v,c)=>`${v} ${c}`,[],()=>'',{period});
                    }""",period)
                    page.evaluate('() => new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(resolve)))')
                    honest_narrow=page.evaluate("""() => {
                      const {chart,series,data}=chartProbe,s=series[0],height=chart.paneSize(0).height;
                      return {height,zero:s.priceToCoordinate(0),
                        ratio:Math.abs(s.priceToCoordinate(121000)-s.priceToCoordinate(118000))/height,
                        values:data.flat().filter(p=>Object.hasOwn(p,'value')).map(p=>p.value),
                        scrollWidth:document.documentElement.scrollWidth,
                        axisWidth:chart.priceScale('right').width(),
                        timeVisible:chart.timeScale().options().timeVisible};
                    }""")
                    assert honest_narrow['values']==[121000,118000] and honest_narrow['scrollWidth']<=320,honest_narrow
                    assert honest_narrow['zero'] is not None and 0<=honest_narrow['zero']<=honest_narrow['height'],honest_narrow
                    assert 0<honest_narrow['ratio']<.05 and honest_narrow['axisWidth']<65,honest_narrow
                    assert honest_narrow['timeVisible']==(period=='1'),honest_narrow
                    print(json.dumps({'engine':engine,'width':320,'period':period,'user_scale_repro':honest_narrow}),flush=True)
                assert not errors, errors
                page.evaluate('area.destroy()')
            finally:
                browser.close()
    assert not failures, '\n'.join(failures)
    print('CHART_SCALE_PASS chromium+webkit/390+320 all-periods synthetic=true network=false financial_writes=false')


if __name__ == '__main__':
    main()
