#!/usr/bin/env python
"""Exercise a synthetic Monobank renewal and authenticated PWA on disposable Postgres."""
from __future__ import annotations

import argparse
import os
import socket
import subprocess
import sys
import time
import urllib.request
import uuid

from billing_lifecycle_acceptance import APP, BOOTSTRAP

USER = 788883
SEED = '''
from datetime import timedelta
from django.utils import timezone
from miniapp.tests import ensure_runtime_finance_tables
from subscriptions import billing
from subscriptions.models import BillingProfile, Payment, Subscription
from users.models import TelegramUser
ensure_runtime_finance_tables()
now = timezone.now().replace(microsecond=0)
u = TelegramUser.objects.create(tg_user_id=788883, first_name='Renewal acceptance', lang='en', base_currency='UAH', onboarding_completed=True, onboarding_version=3, start_date=timezone.localdate())
s = Subscription.objects.create(user=u, status='active', source='payment', provider='monobank', expires_at=now-timedelta(days=2), auto_renew=True)
BillingProfile.objects.create(user=u, wallet_id='synthetic-renewal-wallet', card_token='synthetic-renewal-token', status='active', auto_renew_enabled=True)
Payment.objects.create(user=u, subscription=s, kind='renewal', provider='monobank', provider_payment_id='synthetic-renewal', amount='499.00', currency='UAH', raw_payload={'charge_context': {'reference': 'synthetic-renewal-ref'}})
assert billing.process_monobank_event({'invoiceId': 'synthetic-renewal', 'status': 'processing', 'modifiedDate': now.replace(microsecond=460225).isoformat()})[1]
'''
RECONCILE = '''
from datetime import timedelta
from unittest.mock import patch
from subscriptions import billing
from subscriptions.models import Payment, SubscriptionEvent
from subscriptions.tasks import reconcile_pending_monobank_charges_task
from transactions.models import Transaction
p = Payment.objects.get(provider_payment_id='synthetic-renewal')
before = Transaction.objects.count()
payload = {'invoiceId':p.provider_payment_id, 'reference':'synthetic-renewal-ref', 'status':'success', 'modifiedDate':p.provider_modified_at.replace(microsecond=0).isoformat(), 'ccy':980, 'amount':49900, 'finalAmount':49900}
with patch.object(billing, 'fetch_invoice_status', return_value=payload) as status_read, patch.object(billing, 'charge_wallet_payment', side_effect=AssertionError('unexpected debit')):
    assert reconcile_pending_monobank_charges_task.run()['updated'] == 1, 'provider success was not applied'
    assert reconcile_pending_monobank_charges_task.run()['checked'] == 0
    status_read.assert_called_once_with(p.provider_payment_id)
p.refresh_from_db()
assert p.status == 'paid' and p.subscription.payment_id == p.provider_payment_id
assert p.subscription.expires_at >= p.paid_at+timedelta(days=30)
assert Payment.objects.count() == 1
assert SubscriptionEvent.objects.filter(event_type='mono_renewal_paid').count() == 1
assert Transaction.objects.count() == before
'''


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--server', action='store_true', required=True)
    parser.parse_args()
    from playwright.sync_api import sync_playwright

    allowed = {'PATH', 'SYSTEMROOT', 'WINDIR', 'COMSPEC', 'PATHEXT', 'TEMP', 'TMP',
               'TMPDIR', 'LOCALAPPDATA', 'APPDATA', 'USERPROFILE', 'HOME', 'PLAYWRIGHT_BROWSERS_PATH'}
    env = {key: value for key, value in os.environ.items() if key.upper() in allowed}
    env.update(DJANGO_DEBUG='true', DJANGO_SECRET_KEY=f'synthetic-only-{uuid.uuid4().hex}',
               DJANGO_ALLOWED_HOSTS='127.0.0.1,localhost', MINIAPP_DEV_TG_USER_ID=str(USER),
               SECURE_SSL_REDIRECT='false', SESSION_COOKIE_SECURE='false', CSRF_COOKIE_SECURE='false',
               REDIS_URL='redis://127.0.0.1:63999/0', MONO_API_BASE_URL='http://127.0.0.1:9',
               MONO_MERCHANT_TOKEN='', TELEGRAM_BOT_TOKEN='', MONO_RENEWAL_AMOUNT='49900',
               MONO_RENEWAL_PERIOD_DAYS='30')
    name = f'mcf-renewal-ui-{uuid.uuid4().hex[:12]}'
    container_id = subprocess.check_output([
        'docker', 'run', '-d', '--rm', '--name', name,
        '-e', 'POSTGRES_USER=acceptance', '-e', 'POSTGRES_PASSWORD=synthetic-local-only',
        '-e', 'POSTGRES_DB=acceptance', '-p', '127.0.0.1::5432', 'postgres:16-alpine',
    ], env=env, text=True, timeout=60).strip()
    server = None
    try:
        mapped = subprocess.check_output(['docker', 'port', container_id, '5432/tcp'], env=env, text=True, timeout=10)
        db_port = int(mapped.strip().removeprefix('127.0.0.1:'))
        env['DATABASE_URL'] = f'postgresql://acceptance:synthetic-local-only@127.0.0.1:{db_port}/acceptance'
        for _ in range(60):
            if subprocess.run(['docker', 'exec', container_id, 'pg_isready', '-U', 'acceptance', '-d', 'acceptance'],
                              env=env, stdout=subprocess.DEVNULL, timeout=5).returncode == 0:
                break
            time.sleep(.5)
        else:
            raise RuntimeError('Disposable PostgreSQL not ready')
        args = [sys.executable, '-I', '-c', BOOTSTRAP, str(APP)]
        subprocess.run([*args, 'migrate', '--noinput', '--verbosity', '0'], cwd=APP, env=env, check=True, timeout=90)
        subprocess.run([*args, 'shell', '-c', SEED], cwd=APP, env=env, check=True, timeout=45)
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            port = sock.getsockname()[1]
        base = f'http://127.0.0.1:{port}'
        server = subprocess.Popen([*args, 'runserver', f'127.0.0.1:{port}', '--noreload'], cwd=APP,
                                  env=env, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
        for _ in range(100):
            assert server.poll() is None, 'Local Django server exited'
            try:
                with urllib.request.urlopen(base + '/app/', timeout=1) as response:
                    if response.status == 200:
                        break
            except OSError:
                time.sleep(.25)
        else:
            raise RuntimeError('Local PWA not ready')
        with sync_playwright() as pw:
            browser = pw.chromium.launch()
            try:
                context = browser.new_context(service_workers='block')
                context.route('**/*', lambda route: route.continue_() if route.request.url.startswith(base + '/') else route.abort())
                page = context.new_page()
                page.goto(base + '/app/', wait_until='domcontentloaded')
                auth = page.locator('body').get_attribute('data-dev-auth-url')
                response = context.request.post(base + auth)
                assert response.ok and response.json()['user']['tg_user_id'] == USER

                def access():
                    result = context.request.get(base + '/app/api/settings')
                    assert result.ok
                    return result.json()['access']

                assert access()['mode'] != 'active', 'Expired subscription already grants access'
                subprocess.run([*args, 'shell', '-c', RECONCILE], cwd=APP, env=env, check=True, timeout=45)
                with page.expect_response(lambda res: res.url == base + '/app/api/settings' and res.request.method == 'GET') as refreshed:
                    page.evaluate("fetch('/app/api/settings').then(response => response.json())")
                result = refreshed.value.json()['access']
                assert result['mode'] == 'active' and result['access_scope'] == 'personal_full', result
            finally:
                browser.close()
    finally:
        if server is not None:
            server.terminate()
            server.wait(timeout=10)
        subprocess.run(['docker', 'rm', '-f', container_id], env=env, check=True, capture_output=True, timeout=30)
    print('PASS: synthetic renewal applied exactly once, no new debit or ledger entry, authenticated Chromium PWA access active')


if __name__ == '__main__':
    main()
