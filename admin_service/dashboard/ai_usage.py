"""Content-free parse observations; absent provider facts remain NULL."""
import logging
from django.db import transaction

from dashboard.activity import eligible_users, ingest_ai_usage, record_activity

logger = logging.getLogger(__name__)
FIELDS = ('provider', 'cost', 'currency', 'input_tokens', 'output_tokens')


def active_tariff(user):
    from miniapp.services import resolve_access_decision
    return resolve_access_decision(user).usage_plan


class parse_observation:
    def __init__(self, user, *, channel, event_key, decision=None):
        self.user, self.channel, self.event_key = user, channel, event_key
        self.metadata, self.success = {}, False
        # Freeze the exact authorization decision before the provider call.
        self.tariff = getattr(decision, 'usage_plan', None)
        self.suggestion = None

    def result(self, request, suggestion):
        self.success = suggestion.get('mode') in {'transaction', 'batch', 'redirect'}
        self.suggestion = suggestion
        self.session = getattr(request, 'session', None)

    def __enter__(self):
        try:
            if self.tariff is None:
                self.tariff = active_tariff(self.user)
        except Exception:
            self.tariff = 'unknown'
            logger.warning('AI tariff unavailable', exc_info=False)
        return self

    def capture(self, result):
        if isinstance(result, dict):
            self.metadata = result.pop('_ai_usage', {})
        else:
            self.metadata = getattr(result, 'ai_usage', {})

    def __exit__(self, exc_type, exc, tb):
        try:
            created = False
            parsed = self.success and exc_type is None
            with transaction.atomic():
                if eligible_users().filter(pk=self.user.pk).exists():
                    facts = {k: self.metadata[k] for k in FIELDS if isinstance(self.metadata, dict) and k in self.metadata}
                    facts.setdefault('provider', 'unknown')
                    facts.setdefault('cost', None)
                    import re
                    receipt_key = self.metadata.get('receipt_key') if isinstance(self.metadata, dict) else None
                    event_key = self.event_key
                    if isinstance(receipt_key, str) and re.fullmatch(re.escape(facts['provider'])+r':[a-f0-9]{64}', receipt_key):
                        event_key = receipt_key
                    row, created = ingest_ai_usage(event_key=event_key, channel=self.channel, tariff=self.tariff, **facts)
                    if created:
                        row.parsed, row.corrected, row.confirmed = parsed, False, False
                        row.save(update_fields=['parsed', 'corrected', 'confirmed'])
                        record_activity(self.user, feature=self.channel, success=parsed)
            if created and parsed and self.suggestion and self.session is not None:
                from dashboard.recognition import remember
                remember(self.session, self.user, self.event_key, row, self.suggestion)
        except Exception:
            logger.warning('AI observation unavailable', exc_info=False)


def observe_parse(user, *, channel, event_key, call):
    with parse_observation(user, channel=channel, event_key=event_key) as observation:
        result = call()
        observation.capture(result)
        observation.success = True
        return result
