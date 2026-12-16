"""Monitoring aggregates and internal payment references, without request contents."""
from django.db import models
from django.utils import timezone


class WatchedPayment(models.Model):
    # Deliberately not a cascading FK: losing evidence cannot imply recovery.
    payment_id = models.BigIntegerField(primary_key=True)
    kind = models.CharField(max_length=12)
    checked_at = models.DateTimeField(default=timezone.now, db_index=True)


class PaymentSweep(models.Model):
    """Resume paid discovery across workers; the boundary is not a payment FK."""
    started_at = models.DateTimeField()
    before_paid_at = models.DateTimeField()
    before_payment_id = models.BigIntegerField()


class MonitorSnapshot(models.Model):
    created_at = models.DateTimeField(default=timezone.now, db_index=True)
    checks = models.JSONField(default=list)
    metrics = models.JSONField(default=dict)

    class Meta:
        ordering = ["-created_at", "-id"]


class MonitorIncident(models.Model):
    key = models.CharField(max_length=80, unique=True)
    title = models.CharField(max_length=160)
    detail = models.CharField(max_length=500)
    opened_at = models.DateTimeField(default=timezone.now)
    resolved_at = models.DateTimeField(null=True, blank=True)
    generation = models.PositiveIntegerField(default=1)


class MonitorOutbox(models.Model):
    key = models.CharField(max_length=160, unique=True)
    incident_key = models.CharField(max_length=80, blank=True, db_index=True)
    sent_via = models.CharField(max_length=16, blank=True)
    text = models.TextField()
    created_at = models.DateTimeField(default=timezone.now, db_index=True)
    sent_at = models.DateTimeField(null=True, blank=True)
    attempts = models.PositiveIntegerField(default=0)
    delivered_chat_ids = models.JSONField(default=list)
    last_error = models.CharField(max_length=100, blank=True)
    next_attempt_at = models.DateTimeField(default=timezone.now, db_index=True)
