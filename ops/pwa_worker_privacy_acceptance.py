"""Portable real-browser worker regression; synthetic cookies, no application DB.

Run: python -I -B ops/pwa_worker_privacy_acceptance.py
Requires Playwright and its Chromium and WebKit browser installations.
The actual generator f-string is evaluated with synthetic public asset URLs only.
"""
import ast
import json
import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def generated_worker():
    tree = ast.parse((ROOT / 'admin_service/miniapp/views.py').read_text(encoding='utf-8'))
    function = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'service_worker')
    script = next(n.value for n in function.body if isinstance(n, ast.Assign) and any(isinstance(t, ast.Name) and t.id == 'script' for t in n.targets))
    values = {'MINIAPP_ASSET_VERSION': 'privacy-fixture'}
    for node in ast.walk(script):
        if isinstance(node, ast.Name) and node.id not in values:
            values[node.id] = '/static/miniapp/' + node.id + '.js?v=fixture'
    return eval(compile(ast.Expression(script), '<actual-worker-generator>', 'eval'), {'__builtins__': {}}, values)


def run():
    from playwright.sync_api import sync_playwright
    worker = generated_worker()
    state = {'offline': False, 'denied': False}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            if state['offline']:
                self.connection.shutdown(socket.SHUT_RDWR)
                self.connection.close()
                return
            self.reply(200, 'application/json', b'{"write":"network-only"}')

        def reply(self, status, kind, body):
            self.send_response(status)
            self.send_header('Content-Type', kind)
            self.send_header('Cache-Control', 'private, no-store' if kind == 'text/html' else 'no-cache')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path.startswith('/app/sw.js'):
                return self.reply(200, 'text/javascript', worker.encode())
            if state['offline']:
                self.connection.shutdown(socket.SHUT_RDWR)
                self.connection.close()
                return
            if self.path.startswith('/static/miniapp/'):
                return self.reply(200, 'text/javascript', b'/* public static fixture */')
            if self.path.startswith('/app/api/'):
                return self.reply(200, 'application/json', b'{"actor":"private-api"}')
            if state['denied']:
                return self.reply(403, 'text/html', b'<h1>Access denied</h1>')
            actor = 'A' if 'actor=A' in self.headers.get('Cookie', '') else 'B'
            self.reply(200, 'text/html', ('<h1 id="marker">Synthetic ' + actor + '</h1>').encode())

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    origin = 'http://127.0.0.1:' + str(server.server_port)
    results = []
    failures = []
    try:
        with sync_playwright() as playwright:
            for engine in [playwright.chromium, playwright.webkit]:
                state.update(offline=False, denied=False)
                browser = engine.launch(headless=True)
                context = browser.new_context()
                page = context.new_page()
                checks = {}
                def check(name, condition):
                    checks[name] = bool(condition)
                    if not condition:
                        failures.append(engine.name + ': ' + name)
                try:
                    context.add_cookies([dict(name='actor', value='A', url=origin)])
                    page.goto(origin + '/app/')
                    page.evaluate('''async () => {
                      for (const name of ['unrelated-cache', 'vydno-miniapp-shell-old', 'vydno-miniapp-shell-privacy-fixture', 'vydno-miniapp-shell-private-shell-v2-privacy-fixture', 'vydno-miniapp-shell-private-shell-v2-before-silence']) {
                        const c = await caches.open(name);
                        await c.put('/app/', new Response('Synthetic A legacy'));
                        await c.put('/app/?pwa=1', new Response('Synthetic A query'));
                        if (name.endsWith('before-silence')) await c.put('/static/miniapp/sounds/notify.mp3', new Response('Old synthetic click'));
                      }
                    }''')
                    check('worker has no sound precache', 'sound_manager_url' not in worker and '_sound_url' not in worker and '/sounds/' not in worker)
                    page.evaluate('navigator.serviceWorker.register("/app/sw.js", {scope:"/app/"}).then(() => navigator.serviceWorker.ready)')
                    page.wait_for_function('navigator.serviceWorker.controller !== null')
                    cache_names = page.evaluate('caches.keys()')
                    check('unrelated cache preserved', 'unrelated-cache' in cache_names)
                    check('old owned cache removed', 'vydno-miniapp-shell-old' not in cache_names)
                    check('old click-audio cache removed on upgrade', 'vydno-miniapp-shell-private-shell-v2-before-silence' not in cache_names)
                    page.goto(origin + '/app/?pwa=1')
                    check('actor A online', page.locator('#marker').text_content() == 'Synthetic A')
                    keys = page.evaluate('''async () => {
                      const urls=[]; for(const name of await caches.keys()) {
                        if(name.startsWith('vydno-miniapp-shell-'))
                          for(const r of await (await caches.open(name)).keys()) urls.push(r.url);
                      } return urls;
                    }''')
                    check('no owned cached personalized navigation', not any('/app' == u.split(origin)[-1].split('?')[0].rstrip('/') for u in keys))
                    check('no owned cached UI sound asset', not any('/static/miniapp/sounds/' in url for url in keys))
                    static = '/static/miniapp/privacy-public.js'
                    page.evaluate('(url) => fetch(url).then(r=>r.text())', static)
                    check('POST network bypass', page.evaluate('fetch("/app/api/write", {method:"POST"}).then(r=>r.json()).then(r=>r.write)') == 'network-only')
                    page.evaluate('fetch("/app/api/state").then(r=>r.json())')
                    # Quiesce A before synthetic cookie replacement, independently verify B.
                    page.goto(origin + '/blank')
                    context.add_cookies([dict(name='actor', value='B', url=origin)])
                    independent = browser.new_context()
                    independent.add_cookies([dict(name='actor', value='B', url=origin)])
                    probe = independent.new_page()
                    probe.goto(origin + '/app/')
                    check('independent B identity fixture', probe.locator('#marker').text_content() == 'Synthetic B')
                    independent.close()
                    state['offline'] = True
                    # Closing fixture transport also cuts worker upstream fetch (offline emulation may not).
                    response = page.goto(origin + '/app/?pwa=1')
                    content = page.content()
                    check('offline neutral 503 without prior actor', response.status == 503 and 'Synthetic' not in content)
                    check('offline private no-store', 'no-store' in response.headers.get('cache-control', ''))
                    check('offline retry control', page.locator('a[href="/app/"]').count() == 1)
                    check('public static offline cache', page.evaluate('(url)=>fetch(url).then(r=>r.text())', static) == '/* public static fixture */')
                    check('precache public asset offline', page.evaluate('fetch("/static/miniapp/app_css_url.js?v=fixture").then(r=>r.text())') == '/* public static fixture */')
                    check('API offline bypass', page.evaluate('fetch("/app/api/state").then(()=>false,()=>true)'))
                    check('POST offline bypass', page.evaluate('fetch("/app/api/write", {method:"POST"}).then(()=>false,()=>true)'))
                    state['offline'] = False
                    page.goto(origin + '/app/')
                    check('online recovery current actor', page.locator('#marker').text_content() == 'Synthetic B')
                    state['denied'] = True
                    denied = page.goto(origin + '/app/')
                    check('server denial preserved', denied.status == 403 and 'Access denied' in page.content())
                    state['denied'] = False
                    results.append({'engine': engine.name, 'checks': checks})
                finally:
                    context.close()
                    browser.close()
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
    print(json.dumps({'results': results, 'failures': failures}, indent=2))
    assert not failures, '; '.join(failures)


if __name__ == '__main__':
    run()
