"""Disposable real admin/browser evidence for the owner telemetry surface."""
from datetime import timedelta
from pathlib import Path
from django.contrib.auth import get_user_model
from django.contrib.staticfiles.testing import StaticLiveServerTestCase
from django.conf import settings
from django.utils import timezone
from common.test_helpers import ensure_telegram_user_table
from common.models import MonitorSnapshot
from dashboard.tests_control import seed


class OwnerBrowserTests(StaticLiveServerTestCase):
    def test_resource_history_and_freshness(self):
        from playwright.sync_api import sync_playwright
        ensure_telegram_user_table()
        owner = get_user_model().objects.create_superuser(username='owner_visual_fixture', email='')
        self.client.force_login(owner)
        seed(owner)
        now = timezone.now()
        checks = [dict(label=label, status='OK', detail='Disposable synthetic browser fixture') for label in
                  ('CPU сервера', 'RAM сервера', 'Вільний диск сервера', 'Redis', 'База даних', 'Черга Celery',
                   'Перезапуски контейнерів за 5 хв', 'Зовнішня доступність PWA', 'Контейнери Docker')]
        for index in range(30):
            snapshot = MonitorSnapshot.objects.create(checks=checks, metrics=dict(
                cpu_percent=12 + index % 7 * 3, ram_used_percent=48 + index % 5,
                disk_free_percent=72-index*.1, uptime_seconds=90100, queue_depth=0,
                containers_running=8, containers_unhealthy=0))
            MonitorSnapshot.objects.filter(pk=snapshot.pk).update(created_at=now-timedelta(minutes=29-index))
        import tempfile
        evidence = Path(tempfile.mkdtemp(prefix='owner-dashboard-'))
        evidence.mkdir(parents=True, exist_ok=True)
        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True)
            context = browser.new_context(reduced_motion='reduce', service_workers='block')
            context.add_cookies([dict(name=settings.SESSION_COOKIE_NAME, value=self.client.session.session_key,
                                     url=self.live_server_url)])
            page = context.new_page()
            page.route('**/*', lambda r: r.continue_() if r.request.url.startswith(self.live_server_url+'/') else r.abort())
            errors = []
            page.on('pageerror', lambda e: errors.append(type(e).__name__))
            for width, height in ((1440,1000),(390,844),(320,740)):
                page.set_viewport_size(dict(width=width,height=height))
                page.goto(self.live_server_url+'/')
                page.wait_for_load_state('networkidle')
                self.assertEqual(page.locator('.owner-resource').count(), 3)
                docker = page.locator('.owner-service').filter(has_text='Docker')
                self.assertEqual(docker.locator('.owner-ok').count(), 1)
                self.assertGreaterEqual(page.locator('.owner-spark polyline').count(),3)
                self.assertIn('Свіжий знімок', page.locator('.owner-live').inner_text())
                self.assertIn('0', page.locator('.owner-runtime').inner_text())
                self.assertTrue(page.evaluate('document.documentElement.scrollWidth <= innerWidth'))
                page.screenshot(path=str(evidence/f'fresh-{width}.png'),full_page=True)
            from concurrent.futures import ThreadPoolExecutor
            from django.db import connections
            def set_docker(status):
                try:
                    checks[-1]['status'] = status
                    MonitorSnapshot.objects.filter(pk=snapshot.pk).update(checks=checks,
                        metrics=dict(snapshot.metrics, containers_running=7, containers_unhealthy=0)
                        if status == 'Попередження' else {})
                finally:
                    connections.close_all()
            with ThreadPoolExecutor(max_workers=1) as executor:
                for status, tone in [('Попередження', 'warning'), ('Немає даних', 'unknown')]:
                    executor.submit(set_docker, status).result(timeout=10)
                    page.goto(self.live_server_url+'/?refresh=1', wait_until='networkidle')
                    self.assertIn(status, docker.inner_text())
                    self.assertEqual(docker.locator('.owner-'+tone).count(), 1)
            def change_snapshot(remove=False):
                try:
                    if remove:
                        MonitorSnapshot.objects.all().delete()
                    else:
                        MonitorSnapshot.objects.all().update(created_at=now-timedelta(minutes=10))
                finally:
                    connections.close_all()
            with ThreadPoolExecutor(max_workers=1) as executor:
                executor.submit(change_snapshot).result(timeout=10)
            page.goto(self.live_server_url+'/')
            page.wait_for_load_state('networkidle')
            self.assertIn('Поточний стан не підтверджено',page.locator('.owner-live').inner_text())
            self.assertNotIn('OK',page.locator('.owner-services').inner_text())
            page.screenshot(path=str(evidence/'stale-320.png'),full_page=True)
            with ThreadPoolExecutor(max_workers=1) as executor:
                executor.submit(change_snapshot, True).result(timeout=10)
            page.goto(self.live_server_url+'/')
            page.wait_for_load_state('networkidle')
            self.assertIn('Очікуємо перший знімок',page.locator('.owner-live').inner_text())
            self.assertEqual(page.locator('.owner-spark polyline').count(),0)
            page.screenshot(path=str(evidence/'missing-320.png'),full_page=True)
            self.assertFalse(errors)
            browser.close()
        print('OWNER_BROWSER_PASS screenshots:',str(evidence),flush=True)
