"""Small isolated regression exercise, not a capacity or payment-provider test."""
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from math import ceil
from threading import Barrier
from time import perf_counter
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.db import connections
from django.test import Client, TransactionTestCase, override_settings
from django.utils import timezone

from common.test_helpers import ensure_runtime_finance_tables, ensure_telegram_user_table
from dashboard.load_resources import measure_batch
from dashboard.tests_control import seed
from subscriptions.models import Payment, Subscription
from users.models import TelegramUser


class LoadControl(TransactionTestCase):
    @override_settings(ADMIN_TEST_TELEGRAM_IDS=[8931002])
    def test_cash_snapshot_scope_refresh_expiry_and_failed_refresh(self):
        from dashboard import services
        from django.db import transaction

        ensure_telegram_user_table()
        owner = get_user_model().objects.create_superuser(username='snapshot_owner', email='')
        self.client.force_login(owner)
        user = seed(owner)
        now = timezone.now()
        internal = TelegramUser.objects.create(tg_user_id=8931002, created_at=now)
        Payment.objects.create(user=internal, status='paid', amount=7, currency='UAH', paid_at=now)

        def page(query=''):
            return self.client.get('/?period=7d' + query, secure=True).context_data

        with patch.object(services, 'cash_windows', wraps=services.cash_windows) as calls:
            first = page()
            self.assertEqual(first['cash_summary']['net'], {'UAH': 499})
            self.assertEqual(page()['cash_summary'], first['cash_summary'])
            self.assertEqual(calls.call_count, 1)
            from support.models import SupportCase, SupportMessage
            case = SupportCase.objects.create(user=user)
            SupportMessage.objects.create(case=case, sender_type='user', text='private')
            TelegramUser.objects.filter(pk=user.pk).update(first_name='Changed')
            warm = page('&unused=probe')
            self.assertEqual(warm['queues'][0]['count'], 1)
            self.assertIn('Changed', warm['recent_users'][0]['name'])
            self.assertIn('unused=probe', warm['refresh_url'])
            self.assertEqual(warm['period']['previous_end_at'], first['period']['previous_end_at'])
            self.assertEqual(warm['data_quality']['retrieved_at'], first['data_quality']['retrieved_at'])
            self.assertEqual(page('&include_test_users=1')['cash_summary']['net'], {'UAH': 506})
            self.assertEqual(self.client.get('/?period=yesterday', secure=True).context_data['cash_summary']['net'], {})
            with transaction.atomic():
                Payment.objects.create(user=user, status='paid', amount=23, currency='UAH', paid_at=now)
                self.assertEqual(page()['cash_summary']['net'], {'UAH': 522})
                transaction.set_rollback(True)
            self.assertEqual(page()['cash_summary']['net'], {'UAH': 499})
            Payment.objects.create(user=user, status='paid', amount=11, currency='UAH', paid_at=now)
            refreshed = self.client.get(first['refresh_url'], secure=True).context_data
            self.assertEqual(refreshed['cash_summary']['net'], {'UAH': 510})
            self.assertNotIn('refresh=', refreshed['period']['preset_links'][0]['url'])
            with patch.object(services, 'cash_windows', side_effect=RuntimeError('unavailable')):
                self.assertIsNone(page('&refresh=1')['cash_summary']['net'])
            self.assertEqual(page()['cash_summary']['net'], {'UAH': 510})
            Payment.objects.create(user=user, status='paid', amount=3, currency='UAH', paid_at=now)
            with patch.object(timezone, 'now', return_value=now + timedelta(seconds=15)):
                self.assertEqual(page()['cash_summary']['net'], {'UAH': 513})

    def test_old_history_and_parallel_authenticated_bootstrap(self):
        ensure_telegram_user_table()
        ensure_runtime_finance_tables()
        owner = get_user_model().objects.create_superuser(username='load_owner', email='')
        self.client.force_login(owner)
        user = seed(owner)
        old = timezone.now() - timedelta(days=400)
        # Payment depth and subscriber cardinality are independent load axes.
        # Half the users entered in the chart window; both halves are currently paid.
        now = timezone.now()
        population = 10000
        recent = population // 2
        recent_cash = recent * 5
        for offset in range(0, population, 400):
            members = TelegramUser.objects.bulk_create([
                TelegramUser(tg_user_id=9100000+i, created_at=now-timedelta(days=2 if i < recent else 20))
                for i in range(offset, offset+400)
            ])
            subs = Subscription.objects.bulk_create([
                Subscription(user=member, source='payment', status='active',
                             started_at=member.created_at, expires_at=now+timedelta(days=7)) for member in members
            ])
            Payment.objects.bulk_create([
                Payment(user_id=sub.user_id, subscription=sub, status='paid', kind='renewal',
                        amount=5, currency='UAH', paid_at=sub.started_at) for sub in subs
            ])
        Payment.objects.bulk_create([
            Payment(user=user, status='paid', kind='renewal', amount=5, currency='UAH', paid_at=old)
            for _ in range(10000)
        ], batch_size=400)
        receipt = {'refund_request': {'status': 'success', 'processed_at': old.isoformat()}}
        Payment.objects.bulk_create([
            Payment(user=user, status='refunded', kind='renewal', amount=5, currency='UAH',
                    paid_at=old-timedelta(days=1), raw_payload=receipt) for _ in range(10000)
        ], batch_size=400)
        Payment.objects.create(user=user, status='refunded', kind='renewal', amount=11, currency='UAH',
                               paid_at=old, raw_payload={'refund_request': {
                                   'status': 'success', 'processed_at': timezone.now().isoformat()}})
        # Report costs by category only, never SQL, parameters or row contents.
        def profile():
            costs = {}

            def measure(execute, sql, params, many, context):
                group = ('cash' if 'GROUPING SETS' in sql else
                         'payments' if Payment._meta.db_table in sql else 'other')
                start = perf_counter()
                try:
                    return execute(sql, params, many, context)
                finally:
                    costs.setdefault(group, []).append(perf_counter() - start)

            start = perf_counter()
            with connections['default'].execute_wrapper(measure):
                page = self.client.get('/?period=7d', secure=True)
            print('VCC owner_ms=', round(1000 * (perf_counter() - start)), 'sql_count_ms=',
                  {k: (len(v), round(1000 * sum(v))) for k, v in costs.items()}, flush=True)
            return page, costs

        def check_segments(page):
            values = {row['tone']: row['value'] for row in page.context_data['subscription_distribution']}
            self.assertEqual(values['paid'], population)
            self.assertEqual(sum(row['paid'] for row in page.context_data['user_segment_series']), recent)

        with patch.object(Payment, 'from_db', wraps=Payment.from_db) as hydrate, \
                patch.object(Subscription, 'from_db', wraps=Subscription.from_db) as subscriptions:
            response, cold = profile()
        self.assertEqual(response.status_code, 200)
        check_segments(response)
        self.assertEqual(response.context_data['cash_summary']['gross'], {'UAH': 499 + recent_cash})
        self.assertEqual(response.context_data['cash_summary']['refunds'], {'UAH': 11})
        self.assertEqual(response.context_data['cash_summary']['net'], {'UAH': 488 + recent_cash})
        print('VCC old_paid=10000 old_refunded=10000 late_refund=1 additional_paid_users=', population,
              'Subscription.from_db=', subscriptions.call_count, 'Payment.from_db=', hydrate.call_count, flush=True)
        self.assertLess(subscriptions.call_count, 20)
        self.assertLess(hydrate.call_count, 20)
        self.assertIn('cash', cold)
        repeat, warm = profile()
        self.assertEqual(repeat.context_data['cash_summary'], response.context_data['cash_summary'])
        self.assertNotIn('cash', warm, 'An immediate revisit must not reparse all historical refunds')
        self.assertLessEqual(sum(map(len, warm.values())), 15, 'Warm SQL includes repeated period reads')
        self.assertEqual(Client().get('/app/', secure=True).status_code, 200)

        clients = []
        for i in range(6):
            member = TelegramUser.objects.create(tg_user_id=8941200+i, onboarding_completed=True,
                                                 base_currency='UAH', created_at=timezone.now())
            Subscription.objects.create(user=member, source='admin', status='active',
                                        started_at=timezone.now(), expires_at=timezone.now()+timedelta(days=7))
            client = Client()
            with override_settings(DEBUG=True, MINIAPP_DEV_TG_USER_ID=member.pk):
                login = client.post('/app/api/auth/dev', secure=True)
            self.assertEqual(login.status_code, 200)
            self.assertEqual(login.json()['user']['tg_user_id'], member.pk)
            clients.append((client, member.pk))

        # At 10 samples nearest-rank p95 is simply the maximum. Keep the same
        # forced-refresh frequency and measure a full tail at both client counts.
        iterations = 20

        def batch(path, client, barrier, person=None):
            samples = []
            try:
                barrier.wait(timeout=20)
                for index in range(iterations):
                    start = perf_counter()
                    target = path + '&refresh=1' if person is None and index % 5 == 0 else path
                    result = client.get(target, secure=True)
                    samples.append(round(1000 * (perf_counter() - start)))
                    self.assertEqual(result.status_code, 200)
                    if person is None:
                        self.assertEqual(result.context_data['cash_summary']['net'], {'UAH': 488 + recent_cash})
                        check_segments(result)
                    else:
                        data = result.json()
                        self.assertEqual(data['user']['tg_user_id'], person)
                        self.assertEqual(data['access']['mode'], 'active')
                        self.assertIn('total_balance', data['overview'])
                return samples
            finally:
                connections.close_all()

        for concurrency in (2, 6):
            baseline = None
            for include_admin in (False, True):
                barrier = Barrier(concurrency + int(include_admin))
                with measure_batch(clients=concurrency, admin=include_admin, iterations=iterations) as observe, \
                        ThreadPoolExecutor(max_workers=barrier.parties) as executor:
                    requests = [executor.submit(batch, '/app/api/bootstrap', client, barrier, pk)
                                for client, pk in clients[:concurrency]]
                    if include_admin:
                        admin = executor.submit(batch, '/?period=7d', self.client, barrier)
                    observe(requests + ([admin] if include_admin else []))
                    times = sorted(ms for job in requests for ms in job.result(timeout=90))
                    if include_admin:
                        admin.result(timeout=90)
                p95 = times[ceil(.95*len(times))-1]
                print('VCC authenticated bootstrap clients=', concurrency, 'admin=', include_admin,
                      'samples=', len(times), 'p95_ms=', p95, flush=True)
                self.assertLessEqual(p95, 2000, 'Local authenticated bootstrap exceeded the latency threshold')
                if not include_admin:
                    baseline = p95
                else:
                    self.assertLessEqual(p95, baseline + max(250, baseline // 2), 'Excess admin overhead')
