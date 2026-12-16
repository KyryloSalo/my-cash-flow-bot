from datetime import timedelta
from decimal import Decimal
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.test import TestCase, override_settings
from django.urls import reverse
from django.utils import timezone

from bot_events.models import BotEvent
from broadcasts.models import Broadcast, BroadcastRecipient
from common.test_helpers import ensure_telegram_user_table
from dashboard import services
from subscriptions.models import Payment
from users.models import TelegramUser


def seed(admin):
    now = timezone.now()
    user = TelegramUser.objects.create(tg_user_id=8931001, username='demo_vcc', first_name='Тест',
                                       created_at=now, last_seen_at=now, onboarding_completed=True)
    BotEvent.objects.create(user=user, event_type='parse_error', source='bot', success=False)
    BotEvent.objects.create(user=user, event_type='onboarding_failed', source='bot', success=False)
    broadcast = Broadcast.objects.create(title='Тест', created_by=admin)
    BroadcastRecipient.objects.create(broadcast=broadcast, user=user, status='failed')
    for status in ('failed', 'paid'):
        Payment.objects.create(user=user, status=status, kind='renewal', amount=Decimal('499'),
                               currency='UAH', paid_at=now if status == 'paid' else None)
    return user


@override_settings(ADMIN_TEST_TELEGRAM_IDS=[8931002])
class ControlTests(TestCase):
    def test_analytics_uses_registered_admin_site_and_rejects_staff(self):
        url = reverse('admin:control_analytics')
        self.assertContains(self.client.get(url), 'Регулярний дохід зараз')
        staff = get_user_model().objects.create_user(username='analytics_staff', is_staff=True)
        self.client.force_login(staff)
        self.assertEqual(self.client.get(url).status_code, 403)

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        ensure_telegram_user_table()

    def setUp(self):
        self.admin = get_user_model().objects.create_superuser(username='test_admin', email='')
        self.client.force_login(self.admin)
        self.user = seed(self.admin)
        for name in ('_check_worker', '_check_redis', '_check_telegram_api'):
            mocked = patch.object(services, name, return_value={'status': 'test'})
            setattr(self, name, mocked.start())
            self.addCleanup(mocked.stop)

    def page(self):
        response = self.client.get('/?period=today', secure=True)
        self.assertEqual(response.status_code, 200)
        return response.context_data

    def test_index_builds_one_permission_filtered_menu_per_request(self):
        from common.admin_site import admin_site

        staff = get_user_model().objects.create_user(username='menu_staff', is_staff=True)
        for actor in (self.admin, staff):
            with self.subTest(owner=actor.is_superuser):
                self.client.force_login(actor)
                with patch.object(admin_site, 'get_app_list', wraps=admin_site.get_app_list) as menus:
                    data = self.page()
                self.assertEqual(menus.call_count, 1)
                self.assertEqual(data['app_list'], data['available_apps'])
                self.assertEqual('cash_summary' in data, actor.is_superuser)

    def test_exact_links(self):
        other = TelegramUser.objects.create(tg_user_id=8931002, created_at=timezone.now())
        Payment.objects.create(user=other, status='failed', kind='renewal', amount=10)
        old = Payment.objects.create(user=self.user, status='rejected', kind='renewal', amount=10)
        Payment.objects.filter(pk=old.pk).update(created_at=timezone.now()-timedelta(days=4))
        ctx = self.page()
        for item in ctx['attention_items'] + ctx['daily_kpis'][:2]:
            with self.subTest(label=item['label']):
                response = self.client.get(item['url'], secure=True)
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.context_data['cl'].result_count, item['value'])
        self.assertEqual(ctx['attention_items'][0]['value'], 1)

    def test_crm_family_until_follows_active_sponsor_not_personal_plan(self):
        from common.admin_site import admin_site
        from common.test_helpers import ensure_runtime_finance_tables
        from django.db import connection
        from subscriptions.models import Subscription
        from users.admin import TelegramUserAdmin
        ensure_runtime_finance_tables()
        now = timezone.now()
        owner = TelegramUser.objects.create(tg_user_id=8931090, created_at=now)
        sponsor = Subscription.objects.create(user=owner, status='active', source='payment',
                                              expires_at=now + timedelta(days=10))
        personal = Subscription.objects.create(user=self.user, status='active', source='payment',
                                               expires_at=now + timedelta(days=3))
        with connection.cursor() as cursor:
            cursor.execute("INSERT INTO families (name,owner_user_id,status,created_at,updated_at) "
                           "VALUES ('Demo',%s,'active',now(),now()) RETURNING id", [owner.pk])
            family_id, = cursor.fetchone()
            for person, role in ((owner, 'owner'), (self.user, 'member')):
                cursor.execute("INSERT INTO family_members (family_id,user_id,role,status,joined_at,created_at,updated_at) "
                               "VALUES (%s,%s,%s,'active',now(),now(),now())", [family_id, person.pk, role])
        admin = TelegramUserAdmin(TelegramUser, admin_site)
        crm = admin._build_crm_context(self.user)
        self.assertEqual(crm['app_access'], 'Сімейний')
        self.assertEqual(crm['access_until'], admin._display_datetime(sponsor.expires_at))
        sponsor.expires_at = now - timedelta(days=1)
        sponsor.save()
        crm = admin._build_crm_context(self.user)
        self.assertEqual(crm['app_access'], 'Особистий')
        self.assertEqual(crm['access_until'], admin._display_datetime(personal.expires_at))

    def test_search_time(self):
        url = reverse('admin:users_telegramuser_changelist')
        for term in ('@demo_vcc', ' demo_vcc ', str(self.user.pk)):
            with self.subTest(term=term):
                response = self.client.get(url, {'q': term}, secure=True)
                self.assertEqual(response.context_data['cl'].result_count, 1)
                self.assertIn(timezone.localtime(self.user.last_seen_at).strftime('%H:%M'), response.content.decode()[:200000].split('field-last_seen_short')[-1][:500])

    def test_overview_activity_never_scans_history_on_cold_cache(self):
        from django.core.cache import cache
        from django.db import connection
        from django.test.utils import CaptureQueriesContext
        from dashboard.activity import record_activity

        record_activity(self.user)
        cache.delete('dashboard:activity:v2:overview')
        with CaptureQueriesContext(connection) as queries:
            cold = self.client.get('/', secure=True)
        self.assertEqual(cold.status_code, 200)
        self.assertFalse(any('dashboard_activityday' in q['sql'].lower() for q in queries))
        self.assertContains(cold, 'Очікуємо на перше оновлення')

        from django.conf import settings
        from dashboard.tasks import refresh_activity_overview
        self.assertIn(refresh_activity_overview.name, [entry['task'] for entry in settings.CELERY_BEAT_SCHEDULE.values()])
        refresh_activity_overview.run()
        cache.delete('dashboard:activity:v2:overview')
        with CaptureQueriesContext(connection) as queries:
            fresh = self.client.get('/', secure=True)
        self.assertFalse(any('dashboard_activityday' in q['sql'].lower() for q in queries))
        self.assertEqual(fresh.context_data['activity']['online_5m'], 1)
        self.assertContains(fresh, '1 / 1')
        with patch('dashboard.activity.timezone.now', return_value=timezone.now()+timedelta(minutes=5)):
            stale = self.client.get('/', secure=True)
        self.assertContains(stale, 'Дані застаріли')
        self.assertIsNone(stale.context_data['activity'].get('online_5m'))

    def test_no_probes_or_old_payment_hydration(self):
        Payment.objects.bulk_create([Payment(user=self.user, status='paid', kind='renewal', amount=5, currency='UAH',
                                             paid_at=timezone.now()-timedelta(days=400)) for _ in range(80)])
        with patch.object(Payment, 'from_db', wraps=Payment.from_db) as hydrate:
            ctx = self.page()
        self.assertEqual(ctx['cash_summary']['net'], {'UAH': Decimal('499')})
        self.assertLess(hydrate.call_count, 20)
        for check in (self._check_worker, self._check_redis, self._check_telegram_api):
            check.assert_not_called()

    def test_overview_matches_business_refunds_without_double_counting_payers(self):
        from dashboard.activity import business_report
        now = timezone.now()
        for days in (1, 400):
            Payment.objects.create(user=self.user, amount=17, currency='UAH', status='refunded',
                paid_at=now-timedelta(days=days), raw_payload={'refund_request': {
                    'status':'success', 'processed_at':now.isoformat()}})
        Payment.objects.create(user=self.user, amount=2, currency='USD', status='paid', paid_at=now)
        totals = self.client.get('/?period=7d', secure=True).context_data['cash_summary']
        self.assertEqual(totals['payer_count'], 1)
        self.assertEqual(totals['capture_count'], 3)
        self.assertEqual(totals['refund_count'], 2)
        self.assertEqual(totals['net'], {'UAH': 482, 'USD': 2})
        report = business_report(now=now+timedelta(seconds=1))
        self.assertEqual({r['currency']:r['net'] for r in report['cash']}, totals['net'])

    @override_settings(MINIAPP_OPERATOR_TELEGRAM_IDS=[8931011], PRODUCTION_CANARY_TELEGRAM_IDS=[8931012])
    def test_default_cash_stays_in_sync_with_analytics_for_internal_traffic(self):
        from dashboard.activity import business_report
        from users.models import UserAdminState
        now = timezone.now()
        for pk in (8931011, 8931012, 8931013, 8931002):
            user = TelegramUser.objects.create(tg_user_id=pk, created_at=now)
            Payment.objects.create(user=user, status='paid', kind='renewal', amount=7, currency='UAH', paid_at=now)
            if pk == 8931013:
                UserAdminState.objects.create(telegram_user=user, is_production_canary=True)
                for marker in ({'canary_owned': True}, {'provider': 'canary'}):
                    Payment.objects.create(user=user, status='paid', amount=90, currency='UAH', paid_at=now, **marker)
        # PRODUCTION_CANARY_MODE: the actor's current flag cannot turn historical
        # real transactions into synthetic records. Only explicit test users toggle.
        report = business_report(now=now+timedelta(seconds=1))
        self.assertEqual(report['cash'][0]['net'], 499 + 3 * 7)
        self.assertEqual(self.page()['cash_summary']['net'], {'UAH': 499 + 3 * 7})
        including = self.client.get('/?period=7d&include_test_users=1', secure=True).context_data
        self.assertEqual(including['cash_summary']['net'], {'UAH': 499 + 4 * 7})

    def test_live_queue_is_independent_of_period(self):
        from support.models import SupportCase, SupportMessage
        case = SupportCase.objects.create(user=self.user)
        SupportMessage.objects.create(case=case, sender_type='user', text='private')
        ctx = self.client.get('/?period=yesterday', secure=True).context_data
        self.assertIn('queues', ctx)
        for row in ctx['queues']:
            self.assertEqual(row['count'], 1)
            self.assertEqual(self.client.get(row['url'], secure=True).context_data['cl'].result_count, 1)
        SupportMessage.objects.create(case=case, sender_type='admin', text='private')
        self.assertEqual(self.page()['queues'][0]['count'], 0)

    def test_limited_staff_sees_no_owner_data(self):
        self.client.force_login(get_user_model().objects.create(username='staff', is_staff=True))
        page = self.client.get('/', secure=True)
        self.assertNotContains(page, 'demo_vcc')
        self.assertNotIn('cash_summary', page.context_data)

    def test_owner_can_open_exact_payment_queue_and_staff_cannot(self):
        from common.models import MonitorSnapshot
        payment = Payment.objects.get(user=self.user, status='paid')
        MonitorSnapshot.objects.create(checks=[], metrics={'payment_watch': {
            'missing_ids': [payment.pk], 'delayed_ids': [], 'complete': True,
            'updated_at': timezone.now().isoformat()}})
        home = self.client.get('/', secure=True)
        self.assertContains(home, '/payment-watch/?kind=missing')
        self.assertEqual(home.context_data['payment_watch']['missing'], 1)
        queue = self.client.get('/payment-watch/?kind=missing', secure=True)
        self.assertEqual([r['id'] for r in queue.context_data['rows']], [payment.pk])
        self.client.force_login(get_user_model().objects.create(username='agent', is_staff=True))
        for url in ('/payment-watch/', '/analytics/'):
            self.assertEqual(self.client.get(url, secure=True).status_code, 403)
