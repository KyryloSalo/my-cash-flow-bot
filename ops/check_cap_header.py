"""Offline CAPITAL header regression, synthetic portfolio; no API writes."""
from pathlib import Path
from playwright.sync_api import sync_playwright, expect

ROOT = Path(__file__).resolve().parents[1] / 'admin_service/miniapp'
STATIC = ROOT / 'static/miniapp'
TEMPLATE = (ROOT / 'templates/miniapp/index.html').read_text(encoding='utf8')
BRAND = TEMPLATE.split('<div class="brand">', 1)[1].split('<div class="topbar-utilities">', 1)[0]
BRAND = BRAND.replace("{% static 'miniapp/brand-icon.png' %}", 'brand-icon.png')
INV = (ROOT / 'templates/miniapp/_investments.html').read_text(encoding='utf8').replace('screen inv-screen', 'screen inv-screen is-active')
HTML = f'''<!doctype html><meta charset="utf-8"><div class="topbar"><div class="brand">{BRAND}
<div id="appModeSwitch" class="mode-switch"><a data-app-mode="investments">Інвестиції</a>
<button data-app-mode="finance">Фінанси</button></div></div>
<div data-investments-demo>{INV}</div>
<link rel="stylesheet" href="capital-shell.css"><script src="vydno-mobile.js"></script><script src="capital.js"></script>'''


def route_local(route):
    name = route.request.url.split('?')[0].split('/')[-1]
    if not name:
        route.fulfill(body=HTML, content_type='text/html')
    elif name in {'brand-icon.png', 'capital-shell.css', 'capital.css', 'capital.js', 'vydno-mobile.js'}:
        route.fulfill(path=STATIC / name)
    else:
        route.abort()


def check_header(pw):
    for engine in (pw.chromium, pw.webkit):
        browser = engine.launch()
        page = browser.new_page(has_touch=True)
        page.route('**/*', route_local)
        errors = []
        page.on('pageerror', lambda e: (errors.append(e), print(e.stack)))
        for width in (320, 390, 768, 1024, 1440):
            page.set_viewport_size({'width': width, 'height': 844})
            page.goto('http://localhost/', wait_until='networkidle')
            page.evaluate('''() => {
                const root = document.getElementById('investmentsApp');
                document.querySelector('#appModeSwitch button').onclick=()=>root.classList.remove('is-active');
                root.dispatchEvent(new CustomEvent('vydno:investment-state',{detail:{
                  data:{accounts:[],events:[],instruments:[],valuations:[]},
                  ports:{localDay:()=>'2026-12-25'},esc:String,amount:String,normalizeSearch:String}}));
            }''')
            header = page.locator('vydno-capital header')
            expect(header).to_be_visible(timeout=1800)
            back = header.get_by_role('button', name='Фінанси', exact=True)
            expect(back).to_be_visible(timeout=800)
            expect(header.get_by_role('button', name='Інвестиції', exact=True)).to_have_attribute('aria-pressed', 'true')
            expect(header.locator('.brand')).to_have_text('vydno.capital')
            assert header.locator('.brand img').evaluate('''async e=>{await e.decode();return e.src===document.querySelector('.topbar img').src && e.width===e.height && e.width>=24}''')
            assert header.evaluate('e=>e.scrollWidth<=e.clientWidth')
            assert not errors
            if width == 390:
                header.screenshot(path=str(Path(__file__).resolve().parents[1] / '.hermes' / (engine.name + '-header.png')))
            back.tap(timeout=1800)
            expect(page.locator('.topbar')).to_be_visible()
            print(engine.name, width, 'PASS')
        browser.close()


if __name__ == '__main__':
    with sync_playwright() as pw:
        check_header(pw)
