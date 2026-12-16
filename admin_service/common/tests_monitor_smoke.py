"""Smoke controls: disposable DB and mocked provider only; never real Telegram."""
from io import StringIO
from unittest.mock import patch

from django.core.management import call_command, CommandError
from django.test import TestCase, override_settings

from common.models import MonitorIncident, MonitorOutbox


@override_settings(ADMIN_NOTIFICATIONS_ENABLED=True, ADMIN_TELEGRAM_IDS=[91001],
                   TELEGRAM_BOT_TOKEN='synthetic-never-sent', MONITOR_FALLBACK_WEBHOOK='')
class MonitorSmokeTests(TestCase):
    run_id = '3d424fa7-195d-4941-8e35-42a7f73827e7'

    def command(self, action='plan', **kwargs):
        output = StringIO()
        call_command('monitor_telegram_smoke', action=action, run_id=self.run_id,
                     stdout=output, **kwargs)
        return output.getvalue()

    def test_default_plan_never_mutates_or_sends(self):
        with patch('common.telegram.send_telegram_message') as send:
            output = self.command()
        self.assertIn('"action": "plan"', output)
        self.assertFalse(MonitorIncident.objects.exists())
        self.assertFalse(MonitorOutbox.objects.exists())
        send.assert_not_called()
        self.assertNotIn('91001', output)
        self.assertNotIn('synthetic-never-sent', output)

    def test_explicit_incident_and_recovery_use_existing_delivery_idempotently(self):
        from common.monitoring import deliver_outbox
        from django.utils import timezone
        with patch('common.telegram.send_telegram_message') as send:
            self.command('incident', confirm_production_telegram_smoke=True)
            self.command('incident', confirm_production_telegram_smoke=True)
            send.assert_not_called()
            self.assertEqual(MonitorOutbox.objects.count(), 1)
            event = MonitorOutbox.objects.get()
            self.assertIn('TEST ONLY', event.text)
            self.assertIn(self.run_id, event.text)
            self.assertEqual(deliver_outbox(), 1)
            self.command('recovery', confirm_production_telegram_smoke=True)
            self.command('recovery', confirm_production_telegram_smoke=True)
            self.assertEqual(MonitorOutbox.objects.count(), 2)
            self.assertEqual(deliver_outbox(), 1)
            self.assertEqual(send.call_count, 2)
            self.assertTrue(all(c.kwargs['chat_id'] == 91001 for c in send.call_args_list))
            self.assertIn('RECOVERY', send.call_args.kwargs['text'])
            self.assertIsNotNone(MonitorIncident.objects.get().resolved_at)
            self.assertIn('"telegram_confirmed": true', self.command('status'))
            self.command('incident', confirm_production_telegram_smoke=True)
            self.assertEqual(MonitorOutbox.objects.count(), 2)
            self.assertEqual(deliver_outbox(), 0)

    def test_outbox_namespace_collision_fails_closed(self):
        MonitorOutbox.objects.create(key=f'telegram-smoke:{self.run_id}:1:open',
                                    incident_key='unrelated', text='untrusted')
        with self.assertRaisesMessage(CommandError, 'collision'):
            self.command('incident', confirm_production_telegram_smoke=True)
        self.assertFalse(MonitorIncident.objects.exists())

    def test_mutations_require_explicit_confirmation(self):
        for action in ('incident', 'recovery'):
            with self.subTest(action=action), self.assertRaises(CommandError):
                self.command(action)
        self.assertFalse(MonitorIncident.objects.exists())
        self.assertFalse(MonitorOutbox.objects.exists())

    def test_invalid_configuration_fails_closed_without_writes(self):
        configs = [{'ADMIN_NOTIFICATIONS_ENABLED': False}, {'ADMIN_TELEGRAM_IDS': []},
                   {'ADMIN_TELEGRAM_IDS': [True]}, {'ADMIN_TELEGRAM_IDS': [-1]},
                   {'ADMIN_TELEGRAM_IDS': [91001, 91001]}, {'ADMIN_TELEGRAM_IDS': ['91001']},
                   {'TELEGRAM_BOT_TOKEN': ''}, {'MONITOR_FALLBACK_WEBHOOK': 'https://test.invalid/secret'}]
        for config in configs:
            with self.subTest(config=list(config)), override_settings(**config), self.assertRaises(CommandError):
                self.command('incident', confirm_production_telegram_smoke=True)
        self.assertFalse(MonitorIncident.objects.exists())
        self.assertFalse(MonitorOutbox.objects.exists())

    def test_recovery_requires_telegram_delivery_not_fallback_or_partial(self):
        from django.utils import timezone
        with self.assertRaises(CommandError):
            self.command('recovery', confirm_production_telegram_smoke=True)
        self.command('incident', confirm_production_telegram_smoke=True)
        event = MonitorOutbox.objects.get()
        for via, sent, delivered in [('telegram', None, []), ('webhook', timezone.now(), []),
                                     ('telegram', timezone.now(), []), ('telegram', timezone.now(), [91001, 91002])]:
            event.sent_via, event.sent_at, event.delivered_chat_ids = via, sent, delivered
            event.save()
            with self.subTest(via=via, delivered=delivered), self.assertRaises(CommandError):
                self.command('recovery', confirm_production_telegram_smoke=True)
        self.assertEqual(MonitorOutbox.objects.count(), 1)
        self.assertIsNone(MonitorIncident.objects.get().resolved_at)

    def test_run_id_is_not_normalized_or_echoed_when_invalid(self):
        for run_id in ('secret-token', self.run_id.upper(), self.run_id.replace('-', '')):
            output = StringIO()
            with self.subTest(run_id=run_id), self.assertRaises(CommandError) as error:
                call_command('monitor_telegram_smoke', run_id=run_id, stdout=output)
            self.assertNotIn(run_id, str(error.exception))
            self.assertEqual(output.getvalue(), '')

    def test_does_not_touch_unrelated_monitor_or_business_records(self):
        from common.models import WatchedPayment, MonitorSnapshot, PaymentSweep
        unrelated = MonitorOutbox.objects.create(key='real-incident', incident_key='real', text='real')
        self.command('incident', confirm_production_telegram_smoke=True)
        unrelated.refresh_from_db()
        self.assertEqual(unrelated.attempts, 0)
        self.assertIsNone(unrelated.sent_at)
        self.assertFalse(WatchedPayment.objects.exists())
        self.assertFalse(PaymentSweep.objects.exists())
        self.assertFalse(MonitorSnapshot.objects.exists())

    def test_failed_delivery_has_sanitized_pending_readback_and_blocks_recovery(self):
        from common.monitoring import deliver_outbox
        self.command('incident', confirm_production_telegram_smoke=True)
        with patch('common.telegram.send_telegram_message', side_effect=RuntimeError('SECRET_PROVIDER_URL')):
            self.assertEqual(deliver_outbox(), 0)
        output = self.command('status')
        self.assertIn('"pending": true', output)
        self.assertIn('"telegram_confirmed": false', output)
        self.assertNotIn('SECRET_PROVIDER_URL', output)
        self.assertNotIn('91001', output)
        with self.assertRaises(CommandError):
            self.command('recovery', confirm_production_telegram_smoke=True)

    def test_database_failure_is_sanitized(self):
        from django.db import OperationalError
        with patch('common.models.MonitorIncident.objects.select_for_update',
                   side_effect=OperationalError('SECRET_CONNECTION_STRING')):
            with self.assertRaises(CommandError) as error:
                self.command('status')
        self.assertNotIn('SECRET_CONNECTION_STRING', str(error.exception))
