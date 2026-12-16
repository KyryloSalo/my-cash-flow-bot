from datetime import timedelta

from django.test import TestCase
from django.utils import timezone

from dashboard.activity import acquisition_report, record_activity
from miniapp.models import AcquisitionSession, DurableRegistrationAttribution, FunnelEvent
from users.models import TelegramUser


class PeopleTests(TestCase):
    def setUp(self):
        self.now = timezone.localtime().replace(hour=12, minute=0, second=0, microsecond=0)
        self.at = self.now - timedelta(days=3)

    def register(self, uid, source='social'):
        user = TelegramUser.objects.create(tg_user_id=uid, created_at=self.at - timedelta(hours=1))
        session = AcquisitionSession.objects.create(user=user, utm_source=source, platform='ios',
                                                    expires_at=self.now+timedelta(days=1))
        event = self.event(session, 'registration_completed', user.created_at)
        DurableRegistrationAttribution.objects.create(user=user, registered_at=user.created_at, source_event_id=event.pk)
        return user

    def event(self, session, name, when):
        event = FunnelEvent.objects.create(acquisition_session=session, event_name=name, source='server',
                                           idempotency_key=f'{session.pk}:{name}', payload_hash='test')
        FunnelEvent.objects.filter(pk=event.pk).update(recorded_at=when)
        return event

    def test_payment_alone_is_not_access(self):
        user = self.register(2011)
        self.event(AcquisitionSession.objects.get(user=user), 'payment_success', self.at)
        report = acquisition_report(now=self.now)
        self.assertIn('people', report)
        self.assertEqual(report['people']['registered'], 1)
        self.assertEqual(report['people']['granted'], 0)

    def test_partner_d7_uses_first_action_and_only_closed_local_days(self):
        from dashboard.people import record_grant
        from miniapp.models import PartnerLink
        partner = PartnerLink.objects.create(name='Synthetic')
        for uid, age in ((2071, 8), (2072, 8), (2073, 7)):
            self.at = self.now - timedelta(days=age)
            user = self.register(uid)
            DurableRegistrationAttribution.objects.filter(user=user).update(partner_link=partner)
            record_grant(user.pk, 'partner', at=self.at)
            second = AcquisitionSession.objects.create(user=user, expires_at=self.now)
            self.event(second, 'first_transaction_confirmed', self.at+timedelta(minutes=1))
            if uid != 2072:
                record_activity(user, feature='transaction_confirmed', at=self.at+timedelta(days=7))
        for hour in (0, 12, 23):
            report = acquisition_report(now=self.now.replace(hour=hour))['people']
            row, = report['channels']
            self.assertEqual(row['partner_id'], partner.pk)
            self.assertEqual((row['returned_d7'], row['eligible_d7']), (1, 2))
        tomorrow = (self.now + timedelta(days=1)).replace(hour=0)
        row, = acquisition_report(now=tomorrow)['people']['channels']
        self.assertEqual((row['returned_d7'], row['eligible_d7']), (2, 3))

    def test_person_not_session_and_half_open_activation_window(self):
        from dashboard.people import record_grant
        for uid, source in enumerate(('partner', 'family', 'paid', 'trial'), 2021):
            user = self.register(uid)
            grant = self.now - timedelta(hours=23) if source == 'trial' else self.at
            record_grant(user.pk, source, at=grant)
            record_grant(user.pk, 'paid', at=grant+timedelta(minutes=2))
            second = AcquisitionSession.objects.create(user=user, utm_source='different', expires_at=self.now)
            self.event(second, 'first_transaction_confirmed', grant+timedelta(hours=24 if source=='paid' else 1))
            if source == 'partner':
                record_activity(user, feature='transaction_confirmed', at=grant+timedelta(days=1))
        report = acquisition_report(now=self.now)['people']
        self.assertEqual((report['registered'], report['granted'], report['mature'], report['activated']), (4, 4, 3, 2))
        by_source = {r['source']:r for r in report['channels']}
        self.assertEqual(by_source['partner']['returned_d1'], 1)
        self.assertEqual(by_source['family']['activated'], 1)
        self.assertEqual(by_source['paid']['activated'], 0)
        self.assertEqual(by_source['trial']['mature'], 0)
        self.assertEqual({r['channel'] for r in report['channels']}, {'social'})
