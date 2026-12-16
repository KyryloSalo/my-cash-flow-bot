from datetime import timedelta
from decimal import Decimal

from django.test import TestCase
from django.utils import timezone

from dashboard.activity import business_report
from subscriptions.models import Payment, Plan, Subscription
from users.models import TelegramUser


class BusinessTests(TestCase):
    def setUp(self):
        self.now = timezone.localtime().replace(hour=12, minute=0, second=0, microsecond=0)
        self.plan = Plan.objects.create(name='Family', slug='family-test', duration_days=60)

    def create(self, uid, status='active', currency='UAH', renew=True, kind='renewal'):
        user = TelegramUser.objects.create(tg_user_id=uid, created_at=self.now-timedelta(days=60))
        sub = Subscription.objects.create(user=user, status=status, source='payment', auto_renew=renew,
            amount=300, currency=currency, plan_ref=self.plan,
            started_at=self.now-timedelta(days=50), expires_at=self.now+timedelta(days=10))
        Payment.objects.create(user=user, subscription=sub, kind=kind, amount=300, currency=currency,
                               paid_at=self.now-timedelta(days=1), status='paid')
        return sub

    def test_monthly_rates_are_based_on_paid_owners_not_grants_or_seats(self):
        self.create(1001)
        self.create(1002, currency='USD', kind='retry')
        for uid, status in enumerate(('manual', 'lifetime', 'trial'), 1003):
            self.create(uid, status=status)
        self.create(1006, kind='bind')
        self.create(1007, renew=False)
        TelegramUser.objects.create(tg_user_id=1008, created_at=self.now-timedelta(days=5))
        report = business_report(now=self.now+timedelta(minutes=1))
        self.assertEqual(report['mrr'], {'UAH':Decimal('150'), 'USD':Decimal('150')})
        self.assertEqual(report['population'], 8)
        self.assertEqual(report['arpu'], {'USD':Decimal('18.75'), 'UAH':Decimal('18.75')})
        self.assertIsNone(report['churn'])
        self.assertEqual(report['trial'], 1)

    def test_churn_requires_an_actual_opening_snapshot_and_counts_lost_owners(self):
        from dashboard.recurring import capture_snapshot
        one = self.create(1010)
        self.create(1011)
        Payment.objects.update(paid_at=self.now-timedelta(days=35))
        start = self.now-timedelta(days=30)
        capture_snapshot(now=start)
        Subscription.objects.filter(pk=one.pk).update(status='expired')
        capture_snapshot(now=start+timedelta(minutes=5))
        self.create(1012)
        end = capture_snapshot(now=self.now)
        self.assertEqual(end.members.count(), 2)
        report = business_report(now=self.now)
        self.assertEqual(report['churn']['UAH'], {'opening':2, 'lost':1, 'percent':Decimal('50')})
        self.assertIsNone(business_report(now=self.now+timedelta(days=2))['churn'])

    def test_incomplete_period_is_unknown_not_a_guessed_month(self):
        sub = self.create(1013)
        Subscription.objects.filter(pk=sub.pk).update(plan_ref=None)
        self.assertIsNone(business_report(now=self.now)['mrr']['UAH'])

    def test_billing_effect_takes_precedence_over_mutable_catalog(self):
        sub = self.create(1014)
        Payment.objects.filter(subscription=sub).update(raw_payload={'entitlement_effect': {'days': 30}})
        self.assertEqual(business_report(now=self.now)['mrr']['UAH'], 300)
        Payment.objects.filter(subscription=sub).update(status='refunded')
        self.assertNotIn('UAH', business_report(now=self.now)['mrr'])

    def test_real_grant_after_provider_capture_is_not_dropped(self):
        from dashboard.services import build_current_user_metrics
        from subscriptions.billing import _subscription_snapshot
        sub = self.create(1015)
        sub.started_at = self.now-timedelta(minutes=1)
        sub.payment_id = 'offline-grant'
        sub.save()
        effect = {'days': 30, 'before': {}, 'granted_at': sub.started_at.isoformat(),
                  'after': _subscription_snapshot(sub)}
        Payment.objects.update(provider_payment_id=sub.payment_id, raw_payload={'entitlement_effect': effect})
        self.assertEqual(build_current_user_metrics(now=self.now)['paid_users'], 1)
        report = business_report(now=self.now)
        self.assertEqual(report['mrr'], {'UAH': Decimal('300')})
        from django.template.loader import render_to_string
        html = render_to_string('dashboard/analytics.html', {'activity':{'business':report}})
        self.assertIn('MRR', html)
        self.assertIn('300', html)
        self.assertNotIn('MRR: Невідомо.', html)

    def test_unproven_early_captures_are_not_paid_periods(self):
        from dashboard.services import build_current_user_metrics
        from subscriptions.billing import _subscription_snapshot
        sub = self.create(1016)
        sub.started_at = self.now-timedelta(minutes=1)
        sub.payment_id = 'expected'
        sub.save()
        after = _subscription_snapshot(sub)
        valid = {'granted_at': sub.started_at.isoformat(), 'days': 30, 'after': after}
        for effect in ({}, {'days': 30}, {**valid, 'days': 0}, {**valid, 'granted_at': 'invalid'},
                       {**valid, 'granted_at': (self.now+timedelta(days=1)).isoformat()},
                       {**valid, 'after': {**after, 'payment_id': 'another'}},
                       {**valid, 'after': {**after, 'source': 'admin'}}):
            with self.subTest(effect=effect):
                Payment.objects.update(provider_payment_id=sub.payment_id, raw_payload={'entitlement_effect': effect})
                self.assertEqual(build_current_user_metrics(now=self.now)['paid_users'], 0)
                self.assertNotIn('UAH', business_report(now=self.now)['mrr'])
