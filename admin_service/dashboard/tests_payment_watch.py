from datetime import timedelta
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.test import TestCase, RequestFactory, override_settings
from django.utils import timezone

from common.test_helpers import ensure_telegram_user_table
from common.models import MonitorSnapshot, MonitorIncident, MonitorOutbox
from dashboard import payment_watch
from subscriptions.models import Payment
from users.models import TelegramUser, UserAdminState


@override_settings(ADMIN_TEST_TELEGRAM_IDS=[8950002])
class PaymentWatchTests(TestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        ensure_telegram_user_table()

    def setUp(self):
        self.user = TelegramUser.objects.create(tg_user_id=8950001)
        self.now = timezone.now()

    def payment(self, **kwargs):
        values = dict(user=self.user, amount=499, currency='UAH', provider='monobank',
                      provider_payment_id='synthetic-'+str(Payment.objects.count()),
                      status='paid', paid_at=self.now-timedelta(minutes=8))
        values.update(kwargs)
        return Payment.objects.create(**values)

    def test_confirmed_recent_payment_queues_missing_actual_access(self):
        row = self.payment()
        with patch('miniapp.services.resolve_access', return_value={'mode': 'blocked'}):
            result = payment_watch.collect()
        self.assertEqual(result['missing_ids'], [row.pk])
        self.assertEqual(result['delayed_ids'], [])
        self.assertEqual(MonitorOutbox.objects.count(), 1)
        with patch('miniapp.services.resolve_access', return_value={'mode': 'active'}):
            payment_watch.collect()
        self.assertIsNotNone(MonitorIncident.objects.get(key='payment-watch:missing').resolved_at)
        self.assertEqual(MonitorOutbox.objects.count(), 2)

    def test_excludes_unconfirmed_test_canary_old_future_and_recent(self):
        self.payment(status='pending', paid_at=None)
        self.payment(paid_at=None)
        self.payment(status='refunded')
        self.payment(canary_owned=True)
        self.payment(provider='canary')
        self.payment(paid_at=self.now-timedelta(days=2))
        self.payment(paid_at=self.now+timedelta(minutes=8))
        self.payment(paid_at=self.now-timedelta(minutes=2))
        other = TelegramUser.objects.create(tg_user_id=8950002)
        self.payment(user=other)
        with patch('miniapp.services.resolve_access') as access:
            data = payment_watch.collect()
        self.assertEqual(data['missing_ids'], [])
        access.assert_not_called()

    def test_delayed_processing_needs_recent_provider_evidence(self):
        good = self.payment(status='processing', paid_at=None, provider_modified_at=self.now)
        Payment.objects.filter(pk=good.pk).update(created_at=self.now-timedelta(minutes=8))
        bad = self.payment(status='processing', paid_at=None)
        Payment.objects.filter(pk=bad.pk).update(created_at=self.now-timedelta(minutes=8))
        result = payment_watch.collect()
        self.assertEqual(result['delayed_ids'], [good.pk])
        payment_watch.collect()
        self.assertEqual(MonitorOutbox.objects.count(), 1)

    def test_processing_overflow_advances_and_only_recovers_after_the_last_case(self):
        from common.models import WatchedPayment
        rows = [self.payment(status='processing', paid_at=None, provider_modified_at=self.now) for _ in range(5)]
        ids = [row.pk for row in rows]
        Payment.objects.filter(pk__in=ids).update(created_at=self.now-timedelta(minutes=8))
        with patch.object(payment_watch, 'MAX_ROWS', 2):
            for expected in (2, 4, 5):
                self.assertFalse(payment_watch.collect()['complete'])
                self.assertEqual(WatchedPayment.objects.filter(kind='delayed').count(), expected)
            self.assertEqual(MonitorOutbox.objects.count(), 1)
            Payment.objects.filter(pk__in=ids[:-1]).update(status='failed')
            for _ in range(3):
                payment_watch.collect()
            self.assertEqual(list(WatchedPayment.objects.values_list('pk', flat=True)), ids[-1:])
            self.assertEqual(MonitorOutbox.objects.count(), 1)
            Payment.objects.filter(pk=ids[-1]).update(status='failed')
            self.assertTrue(payment_watch.collect()['complete'])
            self.assertEqual(MonitorOutbox.objects.count(), 2)

    def test_http_uses_exact_snapshot_membership_and_never_resolves_access(self):
        row = self.payment()
        self.payment()
        data = {'missing_ids': [row.pk], 'delayed_ids': [], 'complete': True,
                'updated_at': self.now.isoformat()}
        MonitorSnapshot.objects.create(metrics={'payment_watch': data}, checks=[])
        request = RequestFactory().get('/payment-watch/?kind=missing')
        request.user = get_user_model().objects.create_superuser(username='owner', email='')
        with patch('miniapp.services.resolve_access') as access:
            response = payment_watch.view(request)
            response.render()
        self.assertEqual([r['id'] for r in response.context_data['rows']], [row.pk])
        access.assert_not_called()
        self.assertIn('no-store', response['Cache-Control'])
        request.user.is_superuser = False
        from django.core.exceptions import PermissionDenied
        with self.assertRaises(PermissionDenied):
            payment_watch.view(request)
        self.assertEqual(payment_watch.summary()['missing'], 1)
        MonitorSnapshot.objects.update(created_at=self.now-timedelta(minutes=4))
        self.assertIsNone(payment_watch.summary()['missing'])

    def test_real_access_resolver_detects_missing_entitlement(self):
        row = self.payment()
        result = payment_watch.collect()
        self.assertEqual(result['missing_ids'], [row.pk])

    def test_unknown_access_cannot_raise_false_incident(self):
        self.payment()
        with patch('miniapp.services.resolve_access', return_value={}):
            with self.assertRaises(ValueError):
                payment_watch.collect()
        self.assertFalse(MonitorOutbox.objects.exists())

    def test_background_collector_persists_queue_for_http(self):
        from common import monitor_collect
        self.payment()
        with patch.object(monitor_collect, 'dependencies', return_value=[]), \
             patch.object(monitor_collect, 'read_evidence', return_value={}), \
             patch.object(monitor_collect, 'read_window', side_effect=RuntimeError), \
             patch.object(monitor_collect, 'client'), \
             patch.object(monitor_collect, 'queue_metrics', return_value=(0, 0, 0)), \
             patch('miniapp.services.resolve_access', return_value={'mode': 'blocked'}):
            monitor_collect.collect()
        self.assertEqual(payment_watch.summary()['missing'], 1)
        self.assertEqual(MonitorOutbox.objects.count(), 1)
        self.assertEqual(MonitorOutbox.objects.get().incident_key, 'payment-watch:missing')

    def test_overflow_cannot_recover_incident(self):
        for i in range(3):
            self.payment()
        with patch.object(payment_watch, 'MAX_ROWS', 2), patch('miniapp.services.resolve_access', return_value={'mode': 'active'}):
            result = payment_watch.collect()
        self.assertFalse(result['complete'])
        self.assertFalse(MonitorOutbox.objects.exists())

    def test_oldest_missing_is_discovered_and_recovers_above_real_batch_limit(self):
        from subscriptions.models import Subscription
        missing = self.payment(paid_at=self.now - timedelta(minutes=20))
        other = TelegramUser.objects.create(tg_user_id=8950003)
        Subscription.objects.create(user=other, status='active', source='payment',
                                    expires_at=self.now + timedelta(days=10))
        Payment.objects.bulk_create([
            Payment(user=other, status='paid', amount=499, currency='UAH', provider='monobank',
                    paid_at=self.now - timedelta(minutes=9), provider_payment_id=f'newer-{i}')
            for i in range(payment_watch.MAX_ROWS + 1)
        ])
        first = payment_watch.collect()
        self.assertFalse(first['complete'])
        second = payment_watch.collect()
        self.assertIn(missing.pk, first['missing_ids'] + second['missing_ids'])
        self.assertEqual(second['missing_ids'], [missing.pk])
        self.assertEqual(MonitorOutbox.objects.filter(key__endswith=':open').count(), 1)
        Subscription.objects.create(user=self.user, status='active', source='payment',
                                    expires_at=self.now + timedelta(days=10))
        for _ in range(3):
            payment_watch.collect()
        self.assertIsNotNone(MonitorIncident.objects.get(key='payment-watch:missing').resolved_at)
        self.assertEqual(MonitorOutbox.objects.filter(key__endswith=':recovered').count(), 1)
        self.assertEqual(MonitorOutbox.objects.count(), 2)

    def test_tied_captures_rotate_and_recheck_healthy_under_arrivals(self):
        users = [TelegramUser.objects.create(tg_user_id=8950100+i) for i in range(5)]
        payments = [self.payment(user=u) for u in users]
        seen = set()
        blocked = set()
        def access(user):
            seen.add(user.pk)
            return {'mode': 'blocked' if user.pk in blocked else 'active'}
        with patch.object(payment_watch, 'MAX_ROWS', 2), patch('miniapp.services.resolve_access', side_effect=access):
            payment_watch.collect()
            self.assertEqual(len(seen), 2)
            target = next(p for p in payments if p.user_id in seen)
            blocked.add(target.user_id)
            for tick in range(1, 9):
                self.payment(paid_at=self.now - timedelta(minutes=6))
                with patch('django.utils.timezone.now', return_value=self.now+timedelta(seconds=tick*10)):
                    payment_watch.collect()
            self.assertTrue({u.pk for u in users} <= seen)
            self.assertIsNone(MonitorIncident.objects.get(key='payment-watch:missing').resolved_at)
            self.assertEqual(MonitorOutbox.objects.count(), 1)

    def test_sweep_survives_window_edge_and_failed_page_without_skipping(self):
        oldest = self.payment(paid_at=self.now - timedelta(hours=24) + timedelta(seconds=30))
        newer = TelegramUser.objects.create(tg_user_id=8950110)
        self.payment(user=newer)
        with patch.object(payment_watch, 'MAX_ROWS', 1):
            with patch('django.utils.timezone.now', return_value=self.now), \
                    patch('miniapp.services.resolve_access', return_value={'mode': 'active'}):
                self.assertFalse(payment_watch.collect()['complete'])
            with patch('django.utils.timezone.now', return_value=self.now+timedelta(minutes=1)), \
                    patch('miniapp.services.resolve_access', return_value={}):
                with self.assertRaises(ValueError):
                    payment_watch.collect()
            self.assertFalse(MonitorOutbox.objects.exists())
            with patch('django.utils.timezone.now', return_value=self.now+timedelta(minutes=2)), \
                    patch('miniapp.services.resolve_access', return_value={'mode': 'blocked'}):
                result = payment_watch.collect()
            self.assertEqual(result['missing_ids'], [oldest.pk])
            self.assertEqual(MonitorOutbox.objects.count(), 1)

    def test_recovery_waits_for_tail_and_does_not_flap_between_pages(self):
        first = self.payment()
        with patch('miniapp.services.resolve_access', return_value={'mode': 'blocked'}):
            payment_watch.collect()
        self.payment(paid_at=self.now-timedelta(minutes=9))
        other = TelegramUser.objects.create(tg_user_id=8950111)
        last = self.payment(user=other, paid_at=self.now-timedelta(minutes=10))
        with patch.object(payment_watch, 'MAX_ROWS', 1), patch('miniapp.services.resolve_access',
                side_effect=lambda user: {'mode': 'blocked' if user.pk == other.pk else 'active'}):
            page = payment_watch.collect()
            self.assertFalse(page['complete'])
            self.assertNotIn(first.pk, page['missing_ids'])
            self.assertEqual(MonitorOutbox.objects.count(), 1)
            self.assertEqual(payment_watch.collect()['missing_ids'], [last.pk])
            self.assertEqual(MonitorOutbox.objects.count(), 1)

    def test_unresolved_members_survive_age_out_until_positive_evidence(self):
        paid = self.payment()
        waiting = self.payment(status='processing', paid_at=None, provider_modified_at=self.now)
        Payment.objects.filter(pk=waiting.pk).update(created_at=self.now-timedelta(minutes=9))
        with patch('miniapp.services.resolve_access', return_value={'mode':'blocked'}):
            payment_watch.collect()
            self.assertEqual(MonitorOutbox.objects.count(), 2)
            with patch('django.utils.timezone.now', return_value=self.now+timedelta(hours=26)):
                data = payment_watch.collect()
                self.assertEqual(data['missing_ids'], [paid.pk])
                self.assertEqual(data['delayed_ids'], [waiting.pk])
                self.assertFalse(MonitorIncident.objects.filter(resolved_at__isnull=False).exists())
                Payment.objects.filter(pk=waiting.pk).update(status='pending')
                self.assertEqual(payment_watch.collect()['delayed_ids'], [waiting.pk])
        Payment.objects.filter(pk=waiting.pk).update(status='failed')
        with patch('miniapp.services.resolve_access', return_value={'mode':'active'}), patch('django.utils.timezone.now', return_value=self.now+timedelta(days=3)):
            data = payment_watch.collect()
            self.assertEqual(data['missing_ids'] + data['delayed_ids'], [])
            self.assertEqual(MonitorOutbox.objects.filter(key__endswith=':recovered').count(), 2)

    def test_disappearance_is_not_proof_of_recovery(self):
        paid = self.payment()
        with patch('miniapp.services.resolve_access', return_value={'mode':'blocked'}):
            payment_watch.collect()
        paid.delete()
        self.assertFalse(payment_watch.collect()['complete'])
        self.assertIsNone(MonitorIncident.objects.get(key='payment-watch:missing').resolved_at)
