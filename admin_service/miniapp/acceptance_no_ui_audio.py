"""Authenticated, read-only PWA silence journey on a disposable PostgreSQL DB."""
import json
import os
from pathlib import Path
from urllib.parse import urlsplit

from django.apps import apps
from django.core.serializers.json import DjangoJSONEncoder
from django.db import connection
from playwright.sync_api import sync_playwright, expect

from miniapp import acceptance_mode_navigation as navigation


AUDIO_PROBE = r"""(() => {
  window.__silenceAttempts = [];
  HTMLMediaElement.prototype.play = function () {
    window.__silenceAttempts.push({kind: 'media-play', tag: this.tagName});
    return Promise.resolve();
  };
  for (const key of ['AudioContext', 'webkitAudioContext']) {
    const Original = window[key];
    if (Original) window[key] = new Proxy(Original, {
      construct(target, args) {
        window.__silenceAttempts.push({kind: 'audio-context'});
        return Reflect.construct(target, args);
      }
    });
  }
})();"""


class PwaSilenceBrowserAcceptance(navigation.CanaryModeBrowserAcceptance):
    # Reuse synthetic identities and real login sessions, not unrelated journeys.
    test_mode_navigation = None
    test_authenticated_intraday_chart_uses_server_response_not_daily_carried_points = None

    def financial_rows(self):
        """Full concrete rows, including unmanaged legacy financial tables."""
        excluded = {'auth', 'contenttypes', 'sessions', 'admin', 'users', 'miniapp',
                    'subscriptions', 'notifications'}
        tables = set(connection.introspection.table_names())
        result = {}
        for model in apps.get_models():
            if model._meta.app_label in excluded or model._meta.proxy:
                continue
            if model._meta.db_table not in tables:
                continue
            rows = list(model._base_manager.order_by(model._meta.pk.name).values())
            result[model._meta.label] = json.dumps(rows, cls=DjangoJSONEncoder, sort_keys=True)
        self.assertIn('accounts.Account', result)
        self.assertIn('investments.InvestmentEvent', result)
        return result

    def test_authenticated_pwa_has_no_ui_audio(self):
        self.assertEqual(connection.vendor, 'postgresql')
        sessions = [self.session_cookie(user) for user in self.users]
        before = self.financial_rows()
        try:
            with sync_playwright() as pw:
                engines = (pw.chromium,) if os.environ.get('OPS_SYNTHETIC_TESTS') == '1' else (pw.chromium, pw.webkit)
                for engine in engines:
                    browser = engine.launch(headless=True)
                    try:
                        for width in (390, 320):
                            for actor in (0, 1, 2):
                                self.silence_journey(browser, engine.name, width, actor, sessions[actor])
                    finally:
                        browser.close()
        finally:
            after = self.financial_rows()
            # Authenticated reads write visit counters. Validate just those rows
            # separately; all other models (including billing analytics) stay frozen.
            self.assertEqual(before.pop('dashboard.ActivityDay'), '[]')
            visits = json.loads(after.pop('dashboard.ActivityDay'))
            changed = sorted(k for k in before.keys() | after.keys() if before.get(k) != after.get(k))
            self.assertEqual(changed, [], 'Financial rows changed during read-only journey')
            print('SILENCE financial-full-rows unchanged', flush=True)
        actors = {user.tg_user_id for user in self.users}
        self.assertEqual({row['user_id'] for row in visits if row['feature'] == 'open'}, actors)
        for row in visits:
            self.assertIn(row['user_id'], actors)
            self.assertIn(row['feature'], {'open', 'dashboard', 'accounts', 'debts', 'investments'})
            self.assertGreater(row['successes'], 0)
            self.assertEqual(row['failures'], 0)

    def silence_journey(self, browser, engine, width, actor, session):
        context = browser.new_context(viewport={'width': width, 'height': 844}, is_mobile=True,
                                      has_touch=True, service_workers='block', reduced_motion='reduce')
        context.add_cookies([session])
        context.add_init_script(AUDIO_PROBE)
        page = context.new_page()
        page.set_default_timeout(15000)
        requests, errors = [], []
        page.on('request', lambda req: requests.append(urlsplit(req.url).path)
                if '/static/miniapp/sounds/' in urlsplit(req.url).path else None)
        page.on('pageerror', lambda error: errors.append(error.name))
        # Never substitute an application response or bypass a canary decision.
        page.route('**/*', lambda route: route.continue_() if route.request.url.startswith(
            self.live_server_url + '/') else route.abort())
        label = f'{engine}-{width}-actor{actor + 1}'
        stage = 'authenticated-load'
        captures = Path(os.environ['SILENCE_CAPTURES'])
        captures.mkdir(parents=True, exist_ok=True)
        try:
            page.goto(self.live_server_url + '/app/?source=pwa', wait_until='networkidle')
            expect(page.locator('#dashboardApp')).to_be_visible()
            # Positive control uses both creation paths on the actual instrumented page.
            prior = page.evaluate('window.__silenceAttempts.length')
            page.evaluate("async () => { await document.createElement('audio').play(); await new Audio().play(); }")
            detected = page.evaluate('window.__silenceAttempts.slice(-2)')
            self.assertEqual([entry['kind'] for entry in detected], ['media-play', 'media-play'])
            self.assertEqual(page.evaluate('window.__silenceAttempts.length'), prior + 2)
            print(f'SILENCE {label} positive-control=2 detected', flush=True)
            # Retain any real startup attempt; clear only our deliberate controls.
            page.evaluate('window.__silenceAttempts.splice(-2, 2)')
            self.assertEqual(prior, 0, 'App attempted audio during startup')
            stage = 'finance-navigation'
            for target in ('money', 'add', 'analytics', 'status', 'overview'):
                page.locator(f'.nav-btn[data-target="{target}"]').click()
                expect(page.locator(f'[data-screen="{target}"].is-active')).to_be_visible()
            page.locator('#settingsBtn').click()
            expect(page.locator('[data-screen="settings"].is-active')).to_be_visible()
            haptic = page.locator('#hapticsEnabledSetting')
            expect(haptic).to_be_visible()
            initial = haptic.is_checked()
            haptic.set_checked(not initial)
            expect(haptic).to_be_checked(checked=not initial)
            haptic.set_checked(initial)
            page.screenshot(path=str(captures / f'{label}-settings.png'), animations='disabled')
            page.locator('.nav-btn[data-target="overview"]').click()
            if actor == 2:
                stage = 'outsider-denial'
                expect(page.locator('#appModeSwitch')).to_be_hidden()
                denial = context.request.get(self.live_server_url + '/app/api/investments/state/')
                self.assertIn(denial.status, (403, 404), 'Outsider investment endpoint not denied')
                print(f'SILENCE {label} outsider-endpoint-denied={denial.status}', flush=True)
            else:
                stage = 'investments'
                with page.expect_response(lambda r: urlsplit(r.url).path == '/app/api/investments/state/') as response:
                    page.locator('#modeInvestmentsLink').click()
                self.assertEqual(response.value.status, 200)
                expect(page.locator('#investmentsApp')).to_be_visible()
                expect(page.locator('#invAccountFilter')).to_contain_text(f'Портфель {actor + 1}')
                app = page.locator('vydno-capital')
                expect(app.locator('.switch')).to_have_text(f'Портфель {actor + 1}')
                expect(app.locator('.hero .ranges button')).to_have_count(7)
                for index, label_text in enumerate(('1Д', '1Т', '1М', '3М', '1Р', 'Увесь час')):
                    button = app.locator(f'[data-a="range:home:{index}"]')
                    expect(button).to_have_text(label_text)
                    button.click()
                    expect(button).to_have_attribute('aria-pressed', 'true')
                for tab, panel in (('wallet', '#walletSearch'), ('ops', '#opSearch'),
                                   ('tax', '.details h2'), ('home', '.hero')):
                    button = app.locator(f'footer [data-a="page:{tab}"]')
                    button.click()
                    expect(button).to_have_attribute('aria-current', 'page')
                    expect(app.locator(panel)).to_be_visible()
                page.screenshot(path=str(captures / f'{label}-investments.png'), animations='disabled')
                app.locator('[data-a="settings"]').click()
                app.locator('#modal [data-a="finance"]').click()
                expect(page.locator('[data-screen="overview"].is-active')).to_be_visible()
            stage = 'silence-assertions'
            page.wait_for_load_state('networkidle')
            expect(page.locator('#soundSettingsCard, #soundEnabledSetting, #achievementSoundsEnabledSetting, '
                                '#soundPreviewButton, #aiVoiceStartCue, audio, '
                                'script[src*="sound-manager"], [data-sound-base], [src*="/miniapp/sounds/"]')).to_have_count(0)
            self.assertFalse(page.evaluate('window.__silenceAttempts'), 'App attempted audio')
            self.assertFalse(requests, 'App requested sound assets')
            self.assertFalse(errors, 'Browser page errors')
            # Source preservation, not permission capture or a claim of real microphone testing.
            source = (Path(__file__).parent / 'templates/miniapp/index.html').read_text(encoding='utf-8')
            self.assertIn('MediaRecorder', source)
            self.assertIn('getUserMedia', source)
            print(f'SILENCE {label} PASS audio=0 sound-requests=0 microphone-source=preserved', flush=True)
        except Exception as error:
            page.screenshot(path=str(captures / f'{label}-failure.png'), animations='disabled')
            print(f'SILENCE {label} FAIL stage={stage} type={type(error).__name__} page-errors={errors}', flush=True)
            diagnostic = str(error).splitlines()[0]
            if not any(word in diagnostic.lower() for word in ('http', 'token', 'cookie', 'password')):
                print(f'SILENCE {label} diagnostic={diagnostic[:200]}', flush=True)
            # Do not leak Playwright call logs, private request URLs or cookies.
            raise AssertionError(f'Silence acceptance failed: {label} stage={stage}') from None
        finally:
            context.close()
