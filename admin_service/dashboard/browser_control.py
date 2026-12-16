import os
from concurrent.futures import ThreadPoolExecutor
from django.db import connections
from pathlib import Path
from unittest import skipUnless
from django.contrib.auth import get_user_model
from django.contrib.staticfiles.testing import StaticLiveServerTestCase
from django.conf import settings
from django.urls import reverse
from django.utils import timezone
from common.test_helpers import ensure_telegram_user_table
from dashboard.tests_control import seed
from users.models import TelegramUser


def publish_health_state(failed, state):
    from common.monitoring import store_snapshot, transition
    try:
        transition('synthetic-queue', 'Черга не відповідає', 'Синтетична перевірка', failed=failed)
        store_snapshot([dict(label='Черга Celery', status=state, detail='Синтетична перевірка')])
    finally:
        connections.close_all()


@skipUnless(os.getenv('VCC_BROWSER_TEST'), 'Run via ops/control_center_acceptance.py')
class BrowserTest(StaticLiveServerTestCase):
    def test_overview(self):
        from playwright.sync_api import sync_playwright
        ensure_telegram_user_table()
        owner = get_user_model().objects.create_superuser(username='owner', email='')
        self.client.force_login(owner)
        demo = seed(owner)
        from datetime import timedelta
        from django.core.cache import cache
        from dashboard.people import record_grant
        from miniapp.models import DurableRegistrationAttribution
        from subscriptions.models import Payment, Subscription
        now = timezone.now()
        DurableRegistrationAttribution.objects.create(user=demo, registered_at=demo.created_at)
        record_grant(demo.pk, 'paid', at=now)
        sub = Subscription.objects.create(user=demo, source='payment', status='active', auto_renew=True,
            started_at=demo.created_at, expires_at=now+timedelta(days=30), amount=499, currency='UAH')
        Payment.objects.filter(user=demo, status='paid').update(subscription=sub,
            raw_payload={'entitlement_effect':{'days':30}})
        cache.delete('dashboard:activity:v3:detail:' + timezone.localdate().isoformat())
        from dashboard.ai_usage import observe_parse
        observe_parse(demo, channel='photo', event_key='offline-browser', call=lambda: {})
        from dashboard.activity import record_activity
        from dashboard.tasks import refresh_activity_overview
        record_activity(demo)
        refresh_activity_overview.run()
        for i in range(24):
            TelegramUser.objects.create(tg_user_id=8931100+i, username=f'demo{i}', first_name='Марія',
                                        last_seen_at=timezone.now(), created_at=timezone.now())
        with sync_playwright() as p:
            browser = p.chromium.launch()
            Path(os.environ['VCC_BROWSER_TEST']).mkdir(parents=True, exist_ok=True)
            page = browser.new_page()
            page.context.add_cookies([{'name': settings.SESSION_COOKIE_NAME, 'value': self.client.session.session_key,
                                       'url': self.live_server_url}])
            page.route('**/*', lambda r: r.continue_() if r.request.url.startswith(self.live_server_url+'/') else r.abort())
            errors = []
            page.on('pageerror', lambda e: errors.append(str(e)[:120]))
            for width, height in ((390, 844), (1440, 900)):
                page.set_viewport_size(dict(width=width, height=height))
                page.goto(self.live_server_url+reverse('admin:users_telegramuser_changelist'))
                page.wait_for_load_state('networkidle')
                rows = page.locator('#result_list tbody tr')
                visible = rows.evaluate_all('rows => rows.filter(r => r.getBoundingClientRect().bottom <= innerHeight).length')
                print('VCC', width, page.url, 'visible', visible, rows.count(), errors, flush=True)
                page.screenshot(path=str(Path(os.environ['VCC_BROWSER_TEST']) / f'people-{width}.png'))
                self.assertFalse(errors)
                self.assertGreaterEqual(visible, 3)
                checkbox = page.locator('[name="_selected_action"]').first
                checkbox.check(timeout=3000)
                self.assertTrue(page.locator('.bulk-tag-shell').is_visible())
                page.goto(self.live_server_url + '/')
                page.wait_for_load_state('networkidle')
                page.screenshot(path=str(Path(os.environ['VCC_BROWSER_TEST']) / f'overview-{width}.png'))
                self.assertTrue(page.locator('#live-overview').is_visible())
                page.locator('summary').filter(has_text='Продуктова аналітика').click()
                funnel = page.locator('section[aria-labelledby="pwa-funnel-title"]')
                self.assertIn('Прямі входи без лендингу:', funnel.inner_text())
                self.assertEqual(funnel.locator('.dashboard-funnel-row').count(), 3)
                self.assertNotIn('None', funnel.inner_text())
                self.assertIn('1 / 1', page.locator('#live-overview a[href="/analytics/"]').inner_text())
                self.assertTrue(page.locator('.dashboard-presets').is_visible())
                self.assertTrue(page.evaluate('document.documentElement.scrollWidth <= innerWidth'))
                page.locator('#dashboard-user-search').fill('@demo_vcc')
                page.locator('#dashboard-user-search').press('Enter')
                page.wait_for_load_state('networkidle')
                self.assertEqual(rows.count(), 1)
                page.goto(self.live_server_url+reverse('admin:users_telegramuser_change', args=[demo.pk]))
                self.assertIn('Доступ у застосунку', page.locator('body').inner_text())
                page.goto(self.live_server_url + reverse('admin:control_analytics'))
                page.wait_for_load_state('networkidle')
                for section in ('#registration-access', '#recurring', '#recognition'):
                    self.assertTrue(page.locator(section).is_visible())
                    page.locator(section).scroll_into_view_if_needed()
                    if section == '#registration-access':
                        page.locator(section + ' summary').click()
                        self.assertIn('Оплата', page.locator(section + ' tbody').inner_text())
                        d7 = page.locator(section + ' td[data-label="Повернення D7"]')
                        self.assertTrue(d7.is_visible())
                        self.assertTrue(d7.evaluate('c => c.getBoundingClientRect().right <= innerWidth'))
                    elif section == '#recognition':
                        self.assertIn('Фото', page.locator(section + ' tbody').inner_text())
                        self.assertIn('Підтверджено', page.locator(section + ' thead').text_content())
                        self.assertTrue(page.locator(section + ' tbody td').evaluate_all(
                            'cells => cells.length === 4 && cells.every(c => c.getBoundingClientRect().right <= '
                            'Math.min(innerWidth, c.closest("table").parentElement.getBoundingClientRect().right + 1))'
                        ), 'Every recognition outcome must fit without horizontal scrolling')
                    else:
                        self.assertIn('499', page.locator(section + ' tbody').inner_text())
                    self.assertTrue(page.locator(section + ' thead th').evaluate_all(
                        'cells => cells.every(c => parseFloat(getComputedStyle(c).paddingRight) >= 8)'))
                    self.assertTrue(page.evaluate('document.documentElement.scrollWidth <= innerWidth'))
                    page.screenshot(path=str(Path(os.environ['VCC_BROWSER_TEST']) / f'{section[1:]}-{width}.png'))
                self.assertFalse(errors)
                for failed in (True, False):
                    state = 'Помилка' if failed else 'OK'
                    with ThreadPoolExecutor(max_workers=1) as publisher:
                        publisher.submit(publish_health_state, failed, state).result(timeout=10)
                    page.goto(self.live_server_url + '/healthcheck/?window=24h')
                    self.assertEqual(page.locator('#monitor-title').inner_text(), 'Система зараз — ' + state)
                    self.assertEqual(page.get_by_text('Черга не відповідає', exact=True).count(), int(failed))
                    self.assertFalse(errors)
                print('VCC monitor failure/recovery', width, flush=True)
            browser.close()
