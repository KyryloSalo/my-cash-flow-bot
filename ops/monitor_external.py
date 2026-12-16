"""Independent public HTTP monitor (stdlib) or separate disposable browser job.

MONITOR_ALERT_WEBHOOK and MONITOR_FALLBACK_WEBHOOK are operator-configured HTTPS
JSON receivers (for example an independent paging service). They are not URLs
on the monitored server. No application credentials or customer data are needed.
"""
import argparse
import http.client
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from uuid import uuid4
from urllib.request import Request, urlopen
from urllib.parse import urlsplit
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, build_opener

MAX_SHELL_BYTES = 2 * 1024 * 1024
TITLES = {
    'shell': 'Зовнішня доступність PWA',
    'public_startup': 'Запуск PWA: сторінка, маніфест, service worker, bootstrap',
    'isolated_auth': 'Ізольована PWA: вхід, доступ і підтвердження операції',
}


def advance(state, healthy, notify, *, signal='shell'):
    state = dict(state)
    state['pending'] = list(state.get('pending', []))
    state["failures"] = 0 if healthy else min(1000, state.get("failures", 0) + 1)
    opened = state.get("opened", False)
    if (not opened and state["failures"] >= 2) or (opened and healthy):
        state["opened"] = not opened
        state['pending'].append({'state': 'open' if not opened else 'recovered', 'signal': signal,
                                 'title': TITLES[signal], 'event_id': uuid4().hex,
                                 'observed_at': datetime.now(timezone.utc).isoformat()})
    return flush(state, notify) if notify is not None else state


def flush(state, notify):
    # Preserve old transitions in order, bounded per execution. Never silently
    # discard undelivered events; unavailable channels leave a durable outbox.
    for index, event in enumerate(state["pending"]):
        if index >= 10 or not notify(event):
            state["pending"] = state["pending"][index:]
            break
    else:
        state["pending"] = []
    return state


def probe(url, marker):
    if urlsplit(url).scheme != "https":
        raise ValueError("HTTPS required")
    try:
        with urlopen(Request(url, headers={"User-Agent": "Vydno-Independent-Monitor/1"}), timeout=5) as response:
            if response.status != 200 or not marker.strip():
                return False
            body = response.read(MAX_SHELL_BYTES + 1)
            return len(body) <= MAX_SHELL_BYTES and marker.encode() in body
    except Exception:
        return False


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def fetch_step(url):
    try:
        response = build_opener(NoRedirect()).open(Request(url, headers={
            'User-Agent': 'Vydno-Independent-Journey/1', 'Cache-Control': 'no-cache',
        }), timeout=4)
    except HTTPError as error:
        response = error
    with response:
        body = response.read(MAX_SHELL_BYTES + 1)
        if len(body) > MAX_SHELL_BYTES:
            raise ValueError('Oversized response')
        return response.status, body


def public_journey(url):
    """No cookies, provider calls or writes. Only attest the public startup path."""
    target = urlsplit(url)
    if (target.scheme != 'https' or not target.hostname or target.path != '/app/'
            or target.username or target.password or target.query or target.fragment):
        raise ValueError('Expected the HTTPS /app/ URL')
    failures = 0
    for path in ('', 'manifest.webmanifest', 'sw.js', 'api/bootstrap'):
        try:
            status, body = fetch_step(url + path)
            if not path:
                ok = status == 200 and b'id="onboardingShell"' in body
            elif path == 'manifest.webmanifest':
                manifest = json.loads(body)
                ok = (status == 200 and manifest['scope'] == '/app/' and
                      manifest['start_url'] == '/app/?source=pwa' and manifest['display'] == 'standalone')
            elif path == 'sw.js':
                ok = status == 200 and b'vydno-miniapp-shell-' in body and b'self.addEventListener("fetch"' in body
            else:
                ok = status == 401 and json.loads(body)['error']['code'] == 'session_required'
        except (OSError, ValueError, KeyError, TypeError, RecursionError, http.client.HTTPException):
            ok = False
        failures += int(not ok)
    return {'source': 'independent-public-startup', 'observed_at': datetime.now(timezone.utc).isoformat(),
            'public_startup_failures': failures}


def notify(event):
    for variable in ("MONITOR_ALERT_WEBHOOK", "MONITOR_FALLBACK_WEBHOOK"):
        url = os.environ.get(variable, "")
        try:
            if not url or urlsplit(url).scheme != 'https':
                continue
            request = Request(url, data=json.dumps(event).encode(), headers={"Content-Type": "application/json"}, method="POST")
            with urlopen(request, timeout=5) as response:
                if 200 <= response.status < 300:
                    return True
        except Exception:
            pass
    return False


def atomic_json(path, value):
    destination = Path(path)
    with tempfile.NamedTemporaryFile(dir=destination.parent, delete=False) as output:
        temporary = Path(output.name)
        try:
            output.write(json.dumps(value, allow_nan=False).encode())
            output.flush()
            os.fsync(output.fileno())
        except BaseException:
            output.close()
            temporary.unlink(missing_ok=True)
            raise
    try:
        temporary.replace(destination)
    finally:
        temporary.unlink(missing_ok=True)


def deliver(path, state, signals):
    # At-least-once delivery. A receiver can deduplicate retries by event_id.
    atomic_json(path, state)
    for item in signals:
        if item['pending']:
            flush(item, notify)
            atomic_json(path, state)


def isolated_journey():
    """No remote URL, application settings, provider secrets or operator cookies."""
    allowed = set('TEMP TMP TMPDIR HOME PATH APPDATA LOCALAPPDATA USERPROFILE PROGRAMFILES PROGRAMFILES(X86) '
                  'SYSTEMROOT WINDIR COMSPEC PATHEXT PLAYWRIGHT_BROWSERS_PATH'.split())
    env = {key: value for key, value in os.environ.items() if key.upper() in allowed}
    runner = Path(__file__).resolve().with_name('control_center_acceptance.py')
    try:
        result = subprocess.run([sys.executable, '-B', '-X', 'utf8', str(runner),
                                 'dashboard.browser_journey.IsolatedJourney.test_confirm'],
                                cwd=runner.parent.parent, env=env, timeout=165, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, encoding='utf-8', errors='replace')
        lines = result.stdout.splitlines()
        healthy = (result.returncode == 0 and lines.count('VCC_ISOLATED_AUTH_CONFIRMED') == 1
                   and 'OK' in lines and any(line.startswith('Ran 1 test in ') for line in lines))
    except (OSError, subprocess.TimeoutExpired):
        healthy = False
    return {'source': 'independent-isolated-pwa', 'observed_at': datetime.now(timezone.utc).isoformat(),
            'isolated_auth_failures': int(not healthy)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--isolated', action='store_true', help='Separate local browser run on disposable PostgreSQL')
    parser.add_argument('--url')
    parser.add_argument('--marker', help='Expected stable PWA shell marker, not merely HTTP 200')
    parser.add_argument("--state", required=True)
    parser.add_argument("--evidence", required=True, help="Separate JSON report to transport securely to the read-only application mount")
    parser.add_argument('--journey', help='Separate JSON report for the public PWA startup journey')
    args = parser.parse_args()
    if args.isolated and (args.url or args.marker or args.journey):
        parser.error('Isolated mode accepts no public probe arguments')
    if not args.isolated and not (args.url and args.marker and args.marker.strip()):
        parser.error('Public mode requires --url and --marker')
    outputs = [Path(name).resolve() for name in (args.state, args.evidence, args.journey) if name]
    if len(set(outputs)) != len(outputs):
        parser.error('Output files must be distinct')
    path = Path(args.state)
    state = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
    mode = 'isolated_auth' if args.isolated else 'shell'
    if state and state.get('mode', 'shell') != mode:
        parser.error('Use a dedicated state file for each monitor mode')
    state['mode'] = mode
    if args.isolated:
        evidence = isolated_journey()
        state = advance(state, evidence['isolated_auth_failures'] == 0, None, signal=mode)
        deliver(path, state, [state])
        atomic_json(args.evidence, evidence)
        print(json.dumps({'isolated_auth_failures': evidence['isolated_auth_failures'],
                          'opened': state.get('opened', False), 'pending_notifications': len(state['pending'])}))
        return
    state = advance(state, probe(args.url, args.marker), None)
    shell = {'observed_at': datetime.now(timezone.utc).isoformat(), 'source': 'independent-http-monitor',
             'external_pwa_failures': state['failures']}
    signals = [state]
    if args.journey:
        journey = public_journey(args.url)
        state['startup'] = advance(state.get('startup', {}), journey['public_startup_failures'] == 0,
                                   None, signal='public_startup')
    if 'startup' in state:
        signals.append(state['startup'])
    deliver(path, state, signals)
    atomic_json(args.evidence, shell)
    if args.journey:
        atomic_json(args.journey, journey)
    print(json.dumps({'failures': state['failures'], 'opened': state.get('opened', False),
                      'startup_opened': state.get('startup', {}).get('opened', False) if args.journey else None,
                      'pending_notifications': sum(len(s['pending']) for s in signals)}))


if __name__ == "__main__":
    main()
