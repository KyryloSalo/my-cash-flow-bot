from django.db import models
from users.models import TelegramUser


class ActivityDay(models.Model):
    user = models.ForeignKey(TelegramUser, on_delete=models.CASCADE, to_field='tg_user_id')
    day = models.DateField(db_index=True)
    feature = models.CharField(max_length=32)
    first_seen = models.DateTimeField()
    last_seen = models.DateTimeField(db_index=True)
    successes = models.PositiveIntegerField(default=0)
    failures = models.PositiveIntegerField(default=0)

    class Meta:
        constraints = [models.UniqueConstraint(fields=['user', 'day', 'feature'], name='activity_user_day_feature')]
        indexes = [models.Index(fields=['day', 'user'], name='activity_day_user_idx')]


class ActivityOverview(models.Model):
    """Single shared cache entry; contains no person identifiers."""
    generated_at = models.DateTimeField()
    online_5m = models.PositiveIntegerField()
    online_60m = models.PositiveIntegerField()


class AIUsage(models.Model):
    event_key = models.CharField(max_length=128, unique=True)
    recorded_at = models.DateTimeField(db_index=True)
    provider = models.CharField(max_length=32)
    channel = models.CharField(max_length=16)
    tariff = models.CharField(max_length=32)
    currency = models.CharField(max_length=3, default='USD')
    cost = models.DecimalField(max_digits=16, decimal_places=8, null=True)
    provider_cost = models.DecimalField(max_digits=16, decimal_places=8, null=True)
    input_tokens = models.PositiveIntegerField(null=True)
    output_tokens = models.PositiveIntegerField(null=True)
    # Pre-instrumentation receipts do not prove a parse or subsequent actions.
    parsed = models.BooleanField(null=True)
    corrected = models.BooleanField(null=True)
    confirmed = models.BooleanField(null=True)


class FirstAccess(models.Model):
    user = models.OneToOneField(TelegramUser, on_delete=models.CASCADE, related_name='first_access')
    granted_at = models.DateTimeField(db_index=True)
    source = models.CharField(max_length=16)


class RecurringSnapshot(models.Model):
    day = models.DateField(unique=True)
    captured_at = models.DateTimeField()
    population = models.PositiveIntegerField()


class RecurringMember(models.Model):
    snapshot = models.ForeignKey(RecurringSnapshot, related_name='members', on_delete=models.CASCADE)
    owner = models.ForeignKey(TelegramUser, null=True, on_delete=models.SET_NULL)
    currency = models.CharField(max_length=16)
    monthly = models.DecimalField(max_digits=20, decimal_places=8, null=True)

    class Meta:
        constraints = [models.UniqueConstraint(fields=['snapshot', 'owner'], name='recurring_snapshot_owner')]
