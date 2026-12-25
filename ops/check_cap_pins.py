"""Offline trade marker interaction using the real CAPITAL renderer."""
from pathlib import Path
import sys
from playwright.sync_api import sync_playwright, expect
sys.path.insert(0, str(Path(__file__).resolve().parent))
from check_cap_header import STATIC, route_local

with sync_playwright() as pw:
    for engine in (pw.chromium, pw.webkit):
        browser = engine.launch()
        for width in (320, 390, 1024):
            page = browser.new_page(has_touch=True, viewport={'width':width,'height':850})
            page.route('**/*', route_local)
            page.goto('http://localhost/')
            page.evaluate('''() => {
              const root=document.getElementById('investmentsApp');
              root.dispatchEvent(new CustomEvent('vydno:investment-state',{detail:{
                data:{accounts:[],events:[],instruments:[],valuations:[],warnings:[{code:'missing_rate'},{code:'other'}]},
                ports:{localDay:()=>'2026-12-25',warningCopy:w=>[w.code==='missing_rate'?'Розрахунок податків неповний':'Інше попередження']},esc:String,amount:String,normalizeSearch:String}}));
            }''')
            app=page.locator('vydno-capital')
            expect(app.locator('.notice')).to_contain_text('Інше попередження')
            chart=app.locator('.hero .chart')
            page.add_script_tag(path=str(STATIC/'capital-chart.js'))
            chart.evaluate('''el=>{
              window.VydnoPeriods={periodBounds:()=>({start:'2026-11-25',end:'2026-12-25'})};
              const points=Array.from({length:31},(_,i)=>({date:new Date(Date.UTC(2026,10,25+i)).toISOString().slice(0,10),price:String(110-i/4+Math.sin(i))}));
              const events=[0,0,13,30].map((n,id)=>({id,trade_date:points[n].date,quantity:'0.50891058',kind:id%2?'sell':'buy',currency:'USD',instrument_id:'ETH'}));
              CapitalChart.mount(el,{data:{events,portfolio_history:{end:points[30].date},asset_price_histories:{'ETH|USD':{points,status:'available',currency:'USD'}}},instrumentId:'ETH',currency:'USD',period:'30',amount:String,markers:true,onEvent:id=>window.picked=id});
            }''')
            pins=chart.locator('g[role=button]')
            expect(pins).to_have_count(3)
            pins.nth(1).tap()
            rows=chart.locator('details button')
            expect(rows.first).to_be_visible()
            print('first',rows.first.inner_text(),'notice',app.locator('.notice').inner_text(),flush=True)
            assert '2026-12-08' in rows.first.inner_text()
            expect(app.locator('.notice')).not_to_contain_text('Розрахунок податків неповний')
            assert chart.evaluate('e=>e.querySelector("details").getBoundingClientRect().top>=e.querySelector("svg").getBoundingClientRect().bottom-1 && e.scrollWidth<=e.clientWidth')
            expect(chart.locator('.tip')).not_to_be_visible()
            rows.first.tap()
            assert page.evaluate('picked')==2
            pins.first.press('Enter')
            expect(rows).to_have_count(4)
            assert all('2026-11-25' in rows.nth(i).inner_text() for i in range(2))
            if width==390:
                out=Path(__file__).resolve().parents[1]/'.hermes'
                out.mkdir(exist_ok=True)
                chart.screenshot(path=str(out/(engine.name+'-pins.png')))
            page.close()
            print(engine.name,width,'PASS')
        browser.close()
