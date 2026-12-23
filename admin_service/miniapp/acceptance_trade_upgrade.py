"""T10/T11: real prior assets/worker, same-origin Chromium upgrade, synthetic actors.

Run via ops/investments_postgres_acceptance.py; never targets a deployed server.
The prior UI/worker bytes come from the pinned Git object, not a mock worker.
Prior backend remains the candidate backend: this is a UI/worker upgrade probe.
"""
import ast
import json
import mimetypes
import os
from pathlib import Path
import subprocess
import threading
from unittest.mock import patch

from django.contrib.staticfiles.handlers import StaticFilesHandler
from django.http import HttpResponse
from django.template import engines
from playwright.sync_api import sync_playwright, expect

from miniapp import views
from miniapp.acceptance_mode_navigation import CanaryModeBrowserAcceptance

BASELINE = '4cddce1d907971c64a2208a9b47ba1ef987d13f2'
ROOT = Path(__file__).resolve().parents[2]
_STATE = {}


def prior(path):
    return subprocess.check_output(['git', 'show', f'{BASELINE}:{path}'], cwd=ROOT, stderr=subprocess.DEVNULL)


class UpgradeMiddleware:
    """Loopback-only transport seam; no browser response fabrication."""
    def __init__(self, get_response):
        self.get_response = get_response

    def __call__(self, request):
        if request.path == '/app/sw.js':
            _STATE.setdefault('worker_requests', []).append({'old': bool(_STATE.get('old')), 'delayed': bool(_STATE.get('delay_worker'))})
        if request.path == '/app/sw.js' and _STATE.get('old'):
            return _STATE['worker'](request)
        if request.path == '/app/sw.js' and _STATE.get('delay_worker'):
            _STATE['started'].set()
            if not _STATE['release'].wait(20):
                return HttpResponse('upgrade transport timed out', status=503)
        if request.path == '/app/api/investments/state/' and _STATE.get('delay_state'):
            _STATE['state_started'].set()
            if not _STATE['state_release'].wait(20):
                return HttpResponse('state transport timed out', status=503)
        return self.get_response(request)


class TradeUpgradeAcceptance(CanaryModeBrowserAcceptance):
    def test_old_to_new_delayed_network_and_canary_isolation(self):
        folder = Path(os.environ.get('TRADE_UPGRADE_EVIDENCE', str(ROOT / '.hermes/delivery' / os.getenv('HERMES_SESSION_ID', 'trade-local') / 'upgrade')))
        folder.mkdir(parents=True, exist_ok=True)
        report = {'baseline': BASELINE, 'environment': 'local headless Chromium; synthetic tracked browser sessions',
                  'limits': ['not native installed PWA or physical device', 'prior backend is not booted',
                             'prior asset version is pinned baseline SHA, not historical filesystem mtime'], 'checks': []}
        before = self.ledger()
        source = prior('admin_service/miniapp/views.py').decode('utf-8')
        node = next(n for n in ast.parse(source).body if isinstance(n, ast.FunctionDef) and n.name == 'service_worker')
        worker_source = ast.get_source_segment(source, node)
        if worker_source is None:
            self.fail('Cannot extract the previous service worker from the pinned baseline')
        globals_ = dict(vars(views), MINIAPP_ASSET_VERSION=BASELINE[:12])
        exec(compile(worker_source, '<pinned-prior-worker>', 'exec'), globals_)
        old_template = prior('admin_service/miniapp/templates/miniapp/index.html').decode('utf-8')
        old_render, old_serve = views.render, StaticFilesHandler.serve
        assets = {}
        def serve(handler, request):
            if _STATE.get('old') and request.path.startswith('/static/miniapp/'):
                path = 'admin_service/miniapp/static/' + request.path.removeprefix('/static/')
                if path not in assets:
                    try:
                        assets[path] = prior(path)
                    except subprocess.CalledProcessError:
                        return HttpResponse(status=404)
                return HttpResponse(assets[path], content_type=mimetypes.guess_type(path)[0] or 'application/octet-stream')
            return old_serve(handler, request)
        def render(request, template_name, context=None, *args, **kwargs):
            if _STATE.get('old') and template_name == 'miniapp/index.html':
                _STATE['prior_rendered'] = True
                context = dict(context or {}, miniapp_asset_version=BASELINE[:12])
                return HttpResponse(engines['django'].from_string(old_template).render(context, request))
            return old_render(request, template_name, context, *args, **kwargs)
        sessions = [self.session_cookie(u) for u in self.users]
        _STATE.update(old=True, worker=globals_['service_worker'], started=threading.Event(), release=threading.Event(),
                      state_started=threading.Event(), state_release=threading.Event())
        from django.core.handlers.base import BaseHandler
        original_get_response = BaseHandler.get_response
        def get_response(handler, request):
            return UpgradeMiddleware(lambda r: original_get_response(handler, r))(request)
        stage = 'launch'
        try:
            with patch.object(BaseHandler, 'get_response', get_response), patch.object(views, 'render', side_effect=render), \
                    patch.object(StaticFilesHandler, 'serve', serve), sync_playwright() as pw:
                browser = pw.chromium.launch(channel='chrome', headless=True, args=['--disable-gpu',
                    '--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE localhost, EXCLUDE 127.0.0.1'])
                ctx = browser.new_context(viewport={'width':390,'height':844}, service_workers='allow', reduced_motion='reduce')
                try:
                    ctx.add_cookies([sessions[0]])
                    page = ctx.new_page()
                    page.set_default_timeout(15000)
                    stage = 'prior-shell-worker'
                    page.goto(self.live_server_url+'/app/?source=pwa', wait_until='networkidle')
                    expect(page.locator('#modeInvestmentsLink')).to_be_visible()
                    page.evaluate("async () => { await navigator.serviceWorker.register('/app/sw.js?v=prior'); await navigator.serviceWorker.ready; }")
                    page.wait_for_function('navigator.serviceWorker.controller !== null')
                    page.wait_for_function("async () => (await caches.keys()).some(k => k.includes('"+BASELINE[:12]+"'))")
                    old_keys = page.evaluate('caches.keys()')
                    self.assertTrue(_STATE.get('prior_rendered'), 'baseline shell must actually render')
                    self.assertTrue(any(BASELINE[:12] in key for key in old_keys))
                    self.assertTrue(assets, 'actual baseline static bytes must be served')
                    report['prior_static_asset_count'] = len(assets)
                    report['old_cache_names'] = old_keys
                    page.screenshot(path=str(folder/'prior-controlled.png'))
                    report['checks'].append('actual baseline shell/assets and baseline worker installed, controlled, static cache populated')
                    stage = 'delayed-upgrade'
                    _STATE.update(old=False, delay_worker=True)
                    page.evaluate("() => { window.upgradeResult='pending'; navigator.serviceWorker.register('/app/sw.js?v=candidate-upgrade', {updateViaCache:'none'}).then(()=>window.upgradeResult='ok', e=>window.upgradeResult=e.name); }")
                    page.wait_for_function('true')
                    for _ in range(100):
                        if _STATE['started'].is_set():
                            break
                        page.wait_for_timeout(100)
                    report['upgrade_result'] = page.evaluate('window.upgradeResult')
                    report['worker_requests'] = _STATE.get('worker_requests', [])
                    self.assertTrue(_STATE['started'].is_set(), 'new worker request must reach delayed real server')
                    expect(page.locator('#modeInvestmentsLink')).to_be_visible()
                    page.wait_for_timeout(700)
                    _STATE['release'].set()
                    _STATE['delay_worker'] = False
                    page.wait_for_function("async () => { const k=await caches.keys(); return k.some(x=>x.startsWith('vydno-miniapp-shell-')) && !k.some(x=>x.includes('"+BASELINE[:12]+"')); }", timeout=30000)
                    page.close()
                    page = ctx.new_page()
                    page.goto(self.live_server_url+'/app/?source=pwa', wait_until='networkidle')
                    page.wait_for_function('navigator.serviceWorker.controller !== null')
                    self.assertNotEqual(old_keys, page.evaluate('caches.keys()'))
                    self.assertIn(views.MINIAPP_ASSET_VERSION, page.locator('body').get_attribute('data-service-worker-url') or page.content())
                    report['checks'].append('same origin/context/cookies: delayed worker update, old cache removed, reopen new shell without clearing data')
                    stage = 'owners-and-delay'
                    for actor in (0,1):
                        if actor:
                            page.goto('about:blank')
                            ctx.clear_cookies()
                            ctx.add_cookies([sessions[actor]])
                            page.goto(self.live_server_url+'/app/?source=pwa',wait_until='networkidle')
                        expect(page.locator('#modeInvestmentsLink')).to_be_visible()
                        _STATE.update(delay_state=True)
                        _STATE['state_started'].clear()
                        _STATE['state_release'].clear()
                        page.locator('#modeInvestmentsLink').click()
                        self.assertTrue(_STATE['state_started'].wait(10))
                        expect(page.locator('[data-inv-nav=add]')).to_be_disabled()
                        page.wait_for_timeout(700)
                        _STATE['state_release'].set()
                        _STATE['delay_state'] = False
                        expect(page.locator('[data-inv-nav=add]')).to_be_enabled()
                        expect(page.locator('#invAccountFilter')).to_contain_text(f'Портфель {actor+1}')
                        response = ctx.request.get(self.live_server_url+'/app/api/investments/state/')
                        self.assertEqual(response.status,200)
                        self.assertEqual([r['name'] for r in response.json()['accounts']], [f'ДЕМО · Портфель {actor+1}'])
                        page.goto(self.live_server_url+'/app/investments/',wait_until='networkidle')
                        expect(page.locator('#investmentsApp')).to_be_visible()
                        page.screenshot(path=str(folder/f'owner-{actor+1}-new.png'))
                        report['checks'].append(f'synthetic owner {actor+1}: menu, delayed real state, direct link, endpoint, own demo only')
                    stage = 'outsider-and-logout'
                    page.goto('about:blank')
                    ctx.clear_cookies()
                    ctx.add_cookies([sessions[2]])
                    for path in ('/app/?source=pwa','/app/investments/'):
                        page.goto(self.live_server_url+path,wait_until='networkidle')
                        expect(page.locator('#appModeSwitch')).to_be_hidden()
                        expect(page.locator('#investmentsApp')).to_have_count(0)
                    self.assertIn(ctx.request.get(self.live_server_url+'/app/api/investments/state/').status,(401,403,404))
                    page.goto('about:blank')
                    ctx.clear_cookies()
                    ctx.add_cookies([sessions[0]])
                    self.assertEqual(ctx.request.get(self.live_server_url+'/app/api/investments/state/').status,200)
                    self.assertEqual(ctx.request.post(self.live_server_url+'/app/api/auth/logout',data={}).status,200)
                    self.assertIn(ctx.request.get(self.live_server_url+'/app/api/investments/state/').status,(401,403,404))
                    page.goto(self.live_server_url+'/app/investments/',wait_until='networkidle')
                    expect(page.locator('#investmentsApp')).to_have_count(0)
                    expect(page.locator('#appModeSwitch')).to_be_hidden()
                    report['checks'].append('outsider menu/direct/API denied; allowed-owner logout revokes real tracked session and menu/direct/API access')
                    cache_paths = page.evaluate("async () => {const out=[];for(const k of await caches.keys()){for(const r of await (await caches.open(k)).keys())out.push(new URL(r.url).pathname)}return out}")
                    self.assertTrue(cache_paths)
                    self.assertTrue(all(p.startswith('/static/miniapp/') for p in cache_paths))
                    report['checks'].append('Cache Storage contains only public static assets; no shell/account/period/API cache entries')
                finally:
                    _STATE['release'].set()
                    _STATE['state_release'].set()
                    ctx.close()
                    browser.close()
            self.assertEqual(before,self.ledger())
            report['checks'].append('finance balances, scope revisions and event/account counts unchanged')
            report['status'] = 'PASS'
        except Exception as error:
            report.update(status='FAIL', failed_stage=stage, exception=type(error).__name__)
            raise
        finally:
            _STATE.clear()
            (folder/'report.json').write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf-8')
        print('TRADE_UPGRADE PASS: T10/T11 local synthetic; evidence '+str(folder),flush=True)
