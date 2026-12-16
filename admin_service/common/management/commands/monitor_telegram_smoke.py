"""Explicit monitoring-only smoke; enqueue through the existing durable outbox.

This command never drains the global outbox or contacts a provider. The normal
monitor delivery worker must deliver each phase; status is a DB readback, not an
attestation that an operator saw the Telegram message.
"""
import json
from uuid import UUID

from django.conf import settings
from django.core.management.base import BaseCommand, CommandError


class Command(BaseCommand):
    help = 'Plan/read back or explicitly enqueue a TEST ONLY Telegram monitoring smoke.'

    def add_arguments(self, parser):
        parser.add_argument('--run-id', required=True, help='Canonical lowercase UUID; reuse for idempotent retries.')
        parser.add_argument('--action', choices=['plan', 'incident', 'recovery', 'status'], default='plan')
        parser.add_argument('--confirm-production-telegram-smoke', action='store_true',
                            help='Authorize queueing to configured admins via the normal worker (not a dry run).')

    def handle(self, *args, **options):
        run_id = options['run_id']
        try:
            valid = str(UUID(run_id)) == run_id
        except (ValueError, TypeError, AttributeError):
            valid = False
        if not valid:
            raise CommandError('A canonical lowercase UUID run-id is required.')
        from django.db import DatabaseError, transaction
        from django.utils import timezone
        from common.models import MonitorIncident, MonitorOutbox

        action = options['action']
        mutate = action in ('incident', 'recovery')
        if mutate and not options['confirm_production_telegram_smoke']:
            raise CommandError('Queueing requires --confirm-production-telegram-smoke; default plan is read-only.')
        recipients = settings.ADMIN_TELEGRAM_IDS
        if (not settings.ADMIN_NOTIFICATIONS_ENABLED or not settings.TELEGRAM_BOT_TOKEN
                or not isinstance(recipients, (list, tuple)) or not recipients
                or any(type(c) is not int or c <= 0 for c in recipients)
                or len(set(recipients)) != len(recipients)
                or settings.MONITOR_FALLBACK_WEBHOOK):
            raise CommandError('Smoke requires enabled Telegram admin delivery with valid admins and no fallback webhook.')
        key = f'telegram-smoke:{run_id}'
        title = '[TEST ONLY] Telegram monitoring smoke'
        detail = f'TEST ONLY; no business event or service outage. Run: {run_id}'

        def confirmed(event):
            return bool(event and event.sent_at and event.sent_via == 'telegram'
                        and set(event.delivered_chat_ids) == set(recipients))

        try:
            with transaction.atomic():
                incident = MonitorIncident.objects.select_for_update().filter(key=key).first()
                if action == 'incident' and incident is None:
                    incident, _ = MonitorIncident.objects.select_for_update().get_or_create(
                        key=key, defaults={'title': title, 'detail': detail})
                if incident and (incident.title != title or incident.detail != detail or incident.generation != 1):
                    raise CommandError('Smoke namespace collision; no changes made.')
                opening = MonitorOutbox.objects.filter(key=f'{key}:1:open').first()
                recovery = MonitorOutbox.objects.filter(key=f'{key}:1:recovered').first()
                for label, event in [('INCIDENT', opening), ('RECOVERY', recovery)]:
                    expected = f'{title} — {label}\n{detail}\nСистема: /healthcheck/'
                    if event and (event.incident_key != key or event.text != expected):
                        raise CommandError('Smoke outbox namespace collision; no changes made.')
                if action == 'incident' and incident.resolved_at is None:
                    opening, _ = MonitorOutbox.objects.get_or_create(key=f'{key}:1:open', defaults={
                        'incident_key': key, 'text': f'{title} — INCIDENT\n{detail}\nСистема: /healthcheck/'})
                if action == 'recovery':
                    if not incident or not confirmed(opening):
                        raise CommandError('Recovery requires this run\'s incident confirmed delivered to current Telegram admins.')
                    recovery, _ = MonitorOutbox.objects.get_or_create(key=f'{key}:1:recovered', defaults={
                        'incident_key': key, 'text': f'{title} — RECOVERY\n{detail}\nСистема: /healthcheck/'})
                    if incident.resolved_at is None:
                        incident.resolved_at = timezone.now()
                        incident.save(update_fields=['resolved_at'])
                events = []
                for phase, event in [('incident', opening), ('recovery', recovery)]:
                    events.append({'phase': phase, 'queued': event is not None,
                                   'telegram_confirmed': confirmed(event),
                                   'pending': bool(event and not event.sent_at),
                                   'attempts': event.attempts if event else 0})
                result = {'action': action, 'run_id': run_id, 'recipient_count': len(recipients),
                          'incident_state': ('absent' if not incident else 'recovered' if incident.resolved_at else 'open'),
                          'delivery': 'existing-monitor-worker', 'events': events}
        except DatabaseError:
            raise CommandError('Smoke database operation failed; inspect sanitized service diagnostics.') from None
        self.stdout.write(json.dumps(result))
