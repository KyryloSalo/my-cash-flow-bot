"""Scoped investment UX browser acceptance (synthetic local surfaces only)."""
from __future__ import annotations

import argparse
from pathlib import Path
from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[1]
STYLE = ROOT / 'admin_service/miniapp/static/miniapp/pwa-loading.css'
AREA = ROOT / 'admin_service/miniapp/static/miniapp/portfolio-area.js'
VENDOR = ROOT / 'admin_service/miniapp/static/miniapp/vendor/lightweight-charts/lightweight-charts-5.3.0.js'
CHART_MARKUP = '''<section id="mobileHistory" style="width:350px">
  <div class="portfolio-area-frame"><div class="portfolio-area-canvas" style="width:350px;height:300px"></div>
    <div class="portfolio-area-gap-cursor"></div>
    <div class="portfolio-area-scrub" role="slider"></div>
    <output><span></span><strong></strong></output>
    <div class="portfolio-event-timeline"></div></div>
  <p class="portfolio-area-legend" hidden></p>
  <p class="portfolio-area-empty" role="status" hidden></p>
  <button class="chart-unplotted-trades" hidden></button>
  <dialog class="portfolio-trade-sheet" id="portfolioTradeSheet"><strong id="portfolioTradeTitle"></strong><div class="history-trades-detail"></div></dialog>
</section>'''


def skeleton_acceptance():
    with sync_playwright() as pw:
        browser = pw.chromium.launch(headless=True, args=['--disable-gpu'])
        try:
            page = browser.new_page(viewport={'width': 390, 'height': 844}, reduced_motion='no-preference')
            page.set_content('<main id="investmentsApp"><div class="pwa-skeleton pwa-skeleton--dashboard" role="status"><div><span class="pwa-skeleton-line pwa-skeleton-line--0"></span></div></div></main>')
            page.add_style_tag(path=str(STYLE))
            line = page.locator('.pwa-skeleton-line')
            style = line.evaluate('node => { const s=getComputedStyle(node); return {name:s.animationName,duration:parseFloat(s.animationDuration),iterations:s.animationIterationCount,opacity:parseFloat(s.opacity)} }')
            assert style['name'] == 'pwa-loading-pulse' and style['iterations'] == 'infinite', style
            assert 2.4 <= style['duration'] <= 3.2, f'skeleton pulse too fast/slow: {style}'
            before = style['opacity']
            page.wait_for_timeout(650)
            after = line.evaluate('node=>parseFloat(getComputedStyle(node).opacity)')
            assert abs(after-before) >= .025, f'skeleton is not visibly pulsing: {before}, {after}'
            box = page.locator('.pwa-skeleton--dashboard').bounding_box()
            assert box is not None and box['height'] >= 500
            page.emulate_media(reduced_motion='reduce')
            assert line.evaluate('node=>getComputedStyle(node).animationName') == 'none'
        finally:
            browser.close()
    print('INVESTMENT_SKELETON_PASS slow_pulse=true reduced_motion=true min_height=true')


def day_empty_acceptance():
    with sync_playwright() as pw:
        browser = pw.chromium.launch(headless=True, args=['--disable-gpu'])
        try:
            page = browser.new_page(viewport={'width': 390, 'height': 844})
            page.set_content(CHART_MARKUP)
            page.add_script_tag(path=str(AREA))
            page.evaluate('''() => {
              const area=window.createVydnoPortfolioArea(document.querySelector('#mobileHistory'));
              area.update([], value=>value, [], ()=>'', {emptyMessage:'Для 1 дня немає внутрішньоденних котирувань.'});
              window.__destroyArea=()=>area.destroy();
            }''')
            status = page.locator('#mobileHistory .portfolio-area-empty')
            assert status.is_visible() and 'внутрішньоденних котирувань' in status.inner_text()
            assert not page.locator('#mobileHistory .portfolio-area-frame').is_visible()
            assert page.locator('#mobileHistory .portfolio-area-canvas svg').count() == 0
            page.evaluate('window.__destroyArea()')
        finally:
            browser.close()
    print('INVESTMENT_DAY_EMPTY_PASS honest_notice=true phantom_line=false')


def day_available_acceptance():
    with sync_playwright() as pw:
        browser = pw.chromium.launch(headless=True, args=['--disable-gpu'])
        try:
            page = browser.new_page(viewport={'width': 390, 'height': 844}, locale='uk-UA', timezone_id='Europe/Istanbul')
            errors = []
            page.on('pageerror', lambda error: errors.append(str(error)))
            page.set_content(CHART_MARKUP)
            page.add_script_tag(path=str(VENDOR))
            page.add_script_tag(path=str(AREA))
            page.evaluate('''() => {
              const area=window.createVydnoPortfolioArea(document.querySelector('#mobileHistory'));
              const amount=(value,currency)=>`${value} ${currency}`;
              area.update([{date:'2026-12-13T11:00:00+00:00',value:'112.25'},
                {date:'2026-12-13T11:05:00+00:00',value:'114.50'}],amount,[],()=>'',{emptyMessage:'no data'});
              window.__area=area;
            }''')
            assert page.locator('#mobileHistory .portfolio-area-frame').is_visible()
            assert page.locator('#mobileHistory .portfolio-area-canvas canvas').count() > 0
            assert '14:05' in (page.locator('.portfolio-area-scrub').get_attribute('aria-valuetext') or '')
            page.evaluate('''() => window.__area.update([
              {date:'2026-12-12',value:'100'}, {date:'2026-12-13',value:'101'}
            ],(value,currency)=>`${value} ${currency}`,[],()=>'')''')
            assert page.locator('#mobileHistory .portfolio-area-frame').is_visible()
            assert not errors, errors
            page.evaluate('window.__area.destroy()')
        finally:
            browser.close()
    print('INVESTMENT_DAY_AVAILABLE_PASS real_chart=true local_time=true daily_switch=true')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--stage', choices=('skeleton', 'day', 'chart', 'all'), default='all')
    args = parser.parse_args()
    if args.stage in ('skeleton', 'all'):
        skeleton_acceptance()
    if args.stage in ('day', 'all'):
        day_empty_acceptance()
    if args.stage in ('chart', 'all'):
        day_available_acceptance()
