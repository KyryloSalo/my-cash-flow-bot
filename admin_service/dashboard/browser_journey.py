"""Explicit browser probe for ops/control_center_acceptance.py, never the live ledger."""
from datetime import timedelta
from decimal import Decimal
import secrets
from urllib.parse import urlsplit

from django.contrib.staticfiles.testing import StaticLiveServerTestCase
from django.db import connection
from django.test import override_settings
from django.utils import timezone

from accounts.models import Account
from categories.models import Category
from common.test_helpers import ensure_runtime_finance_tables, ensure_telegram_user_table
from miniapp.auth import build_browser_login_token
from miniapp.models import WriteReceipt
from miniapp.onboarding import CURRENT_ONBOARDING_VERSION, onboarding_is_complete
from subscriptions.models import Payment, Subscription
from transactions.models import Transaction
from users.models import TelegramUser


class IsolatedJourney(StaticLiveServerTestCase):
    host = '127.0.0.1'

    @override_settings(MINIAPP_DEV_TG_USER_ID=None, DEBUG=False)
    def test_confirm(self):
        from playwright.sync_api import expect, sync_playwright

        self.assertEqual(connection.vendor, 'postgresql')
        self.assertEqual(connection.settings_dict['HOST'], self.host)
        self.assertEqual(connection.settings_dict['NAME'], 'test_vcc')
        ensure_telegram_user_table()
        ensure_runtime_finance_tables()
        now = timezone.now()
        user = TelegramUser.objects.create(tg_user_id=8943301, lang='uk', base_currency='UAH',
            onboarding_completed=True, onboarding_version=CURRENT_ONBOARDING_VERSION,
            start_date=timezone.localdate(), created_at=now, last_seen_at=now)
        Subscription.objects.create(user=user, source='admin', status='active', started_at=now,
                                    expires_at=now + timedelta(days=1))
        account = Account.objects.create(tg_user=user, label='Synthetic', currency='UAH', account_type='main',
            starting_balance=100, balance=100, is_active=True, created_at=now, updated_at=now)
        categories = {kind: Category.objects.create(tg_user=user, user=user, kind=kind, type=kind,
            name='Synthetic ' + kind, aliases=[], source='manual', is_active=True, sort_order=1,
            created_at=now, updated_at=now) for kind in ('expense', 'income')}
        category = categories['expense']
        self.assertTrue(onboarding_is_complete(user))
        self.assertFalse(Transaction.objects.exists())
        self.assertFalse(Payment.objects.exists())
        base = self.live_server_url
        errors = []
        statuses = []
        stage = 'login'
        with self.settings(MINIAPP_BROWSER_LOGIN_SECRET=secrets.token_hex(32)):
            login = build_browser_login_token(user.pk)
            with sync_playwright() as pw:
                browser = pw.chromium.launch()
                try:
                    page = browser.new_page(service_workers='block', viewport={'width': 390, 'height': 844})
                    page.set_default_timeout(15000)
                    page.route('**/*', lambda route: route.continue_() if route.request.url.startswith(base + '/') else route.abort())
                    page.on('pageerror', lambda _: errors.append('js'))
                    page.on('response', lambda r: statuses.append((r.request.resource_type, r.status)))
                    with page.expect_response(lambda r: urlsplit(r.url).path == '/app/api/bootstrap') as bootstrap:
                        page.goto(base + '/app/login/' + login + '/', wait_until='domcontentloaded')
                    self.assertTrue(page.url == base + '/app/')
                    stage = 'bootstrap'
                    self.assertEqual(bootstrap.value.status, 200)
                    data = bootstrap.value.json()
                    self.assertEqual(data['user']['tg_user_id'], user.pk)
                    self.assertEqual(data['access']['mode'], 'active')
                    expect(page.locator('#dashboardApp')).to_be_visible()
                    stage = 'preview'
                    page.locator('[data-target="add"]').click()
                    page.locator('#txAccount').select_option(value=str(account.pk))
                    page.locator('#txCategory').select_option(value=str(category.pk))
                    page.locator('#txAmount').fill('1')
                    page.locator('#txAmount').blur()
                    expect(page.locator('#txDraftCard')).to_be_visible()
                    stage = 'confirm'
                    with page.expect_response(lambda r: r.url == base + '/app/api/transactions/draft') as draft, \
                            page.expect_response(lambda r: r.url == base + '/app/api/transactions/confirm') as confirmed:
                        page.locator('#txConfirmBtn').click()
                    self.assertEqual(draft.value.status, 200)
                    self.assertEqual(confirmed.value.status, 200)
                    self.assertIs(confirmed.value.json()['idempotent'], False)
                    expect(page.locator('#txDraftCard')).to_be_hidden()
                    self.assertEqual(errors, [])
                except Exception as exc:
                    raise AssertionError(f'Isolated PWA failed at {stage}: {type(exc).__name__}, '
                                         f'js={len(errors)}, responses={statuses[-12:]}') from None
                finally:
                    browser.close()
        account.refresh_from_db()
        self.assertEqual(account.balance, Decimal('99'))
        row = Transaction.objects.get()
        self.assertEqual((row.tg_user_id, row.account_id, row.amount), (user.pk, account.pk, Decimal('1')))
        self.assertEqual(WriteReceipt.objects.count(), 1)
        self.assertFalse(Payment.objects.exists())
        print('VCC_ISOLATED_AUTH_CONFIRMED', flush=True)
