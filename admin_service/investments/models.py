import uuid
from typing import TYPE_CHECKING, ClassVar
from django.db import models
from django.utils import timezone


class InvestmentScope(models.Model):
    if TYPE_CHECKING:
        objects: ClassVar[models.Manager]

    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    owner_user_id = models.BigIntegerField(db_index=True)
    family_id = models.BigIntegerField(null=True, blank=True, db_index=True)
    is_demo = models.BooleanField(default=False)
    revision = models.PositiveIntegerField(default=0)
    created_at = models.DateTimeField(default=timezone.now)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=("owner_user_id", "family_id", "is_demo"), name="uniq_investment_scope_realm", nulls_distinct=False),
            models.CheckConstraint(condition=models.Q(is_demo=False) | models.Q(family_id__isnull=True), name="investment_demo_personal_only"),
        ]


class InvestmentCanaryActivation(models.Model):
    """Protected operator grant for one of the two fixed demo slots."""

    id = models.PositiveSmallIntegerField(primary_key=True, default=1, editable=False)
    scope = models.OneToOneField(InvestmentScope, on_delete=models.CASCADE, related_name='+')
    identity = models.OneToOneField('users.UserAuthIdentity', on_delete=models.CASCADE, related_name='+')
    identity_seal = models.CharField(max_length=64)
    seed_sha256 = models.CharField(max_length=64)

    class Meta:
        constraints = [models.CheckConstraint(condition=models.Q(id__in=(1, 2)), name='investments_canary_activation_slots')]


class InvestmentAccount(models.Model):
    if TYPE_CHECKING:
        objects: ClassVar[models.Manager]

    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    scope = models.ForeignKey(InvestmentScope, on_delete=models.CASCADE, related_name="accounts")
    owner_user_id = models.BigIntegerField(db_index=True)
    family_id = models.BigIntegerField(null=True, blank=True, db_index=True)
    name = models.CharField(max_length=255)
    broker = models.CharField(max_length=255, blank=True, default="")
    cash_mode = models.CharField(max_length=16, choices=(("complete", "Complete"), ("incomplete", "Incomplete")))
    linked_account_id = models.BigIntegerField(null=True, blank=True)
    opening_cash = models.JSONField(default=list, blank=True)
    archived_at = models.DateTimeField(null=True, blank=True)
    voided_at = models.DateTimeField(null=True, blank=True)
    created_at = models.DateTimeField(default=timezone.now)


class Instrument(models.Model):
    if TYPE_CHECKING:
        objects: ClassVar[models.Manager]

    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    scope = models.ForeignKey(InvestmentScope, on_delete=models.CASCADE, related_name="instruments")
    owner_user_id = models.BigIntegerField(db_index=True)
    family_id = models.BigIntegerField(null=True, blank=True, db_index=True)
    name = models.CharField(max_length=255)
    asset_type = models.CharField(max_length=16)
    isin = models.CharField(max_length=32, blank=True, default="")
    listings = models.JSONField(default=list, blank=True)
    tax_classification = models.CharField(max_length=64, blank=True, default="")
    domicile = models.CharField(max_length=2, blank=True, default="")
    voided_at = models.DateTimeField(null=True, blank=True)


class InvestmentEvent(models.Model):
    if TYPE_CHECKING:
        objects: ClassVar[models.Manager]

    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    scope = models.ForeignKey(InvestmentScope, on_delete=models.CASCADE, related_name="events")
    account = models.ForeignKey(InvestmentAccount, on_delete=models.PROTECT, related_name="events")
    owner_user_id = models.BigIntegerField(db_index=True)
    family_id = models.BigIntegerField(null=True, blank=True, db_index=True)
    kind = models.CharField(max_length=64)
    trade_date = models.DateField()
    sequence = models.IntegerField(null=True, blank=True)
    payload = models.JSONField(default=dict)
    external_id = models.CharField(max_length=255, blank=True, default="", db_index=True)
    revision = models.PositiveIntegerField(default=1)
    deleted_at = models.DateTimeField(null=True, blank=True)
    created_at = models.DateTimeField(default=timezone.now)


class PriceSnapshot(models.Model):
    if TYPE_CHECKING:
        objects: ClassVar[models.Manager]

    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    scope = models.ForeignKey(InvestmentScope, on_delete=models.CASCADE, related_name="prices")
    instrument = models.ForeignKey(Instrument, on_delete=models.PROTECT, related_name="prices")
    owner_user_id = models.BigIntegerField(db_index=True)
    family_id = models.BigIntegerField(null=True, blank=True, db_index=True)
    currency = models.CharField(max_length=12)
    price = models.DecimalField(max_digits=40, decimal_places=18)
    price_date = models.DateField()
    source = models.CharField(max_length=32, default="manual")
    voided_at = models.DateTimeField(null=True, blank=True)
    created_at = models.DateTimeField(default=timezone.now)


class IdempotencyReceipt(models.Model):
    if TYPE_CHECKING:
        objects: ClassVar[models.Manager]

    id = models.BigAutoField(primary_key=True)
    scope = models.ForeignKey(InvestmentScope, on_delete=models.CASCADE, related_name="receipts")
    actor_user_id = models.BigIntegerField(db_index=True)
    key = models.CharField(max_length=255)
    digest = models.CharField(max_length=64)
    result = models.JSONField()
    created_at = models.DateTimeField(default=timezone.now)

    class Meta:
        constraints = [models.UniqueConstraint(fields=("scope", "actor_user_id", "key"), name="uniq_investment_idempotency")]


class InvestmentProfile(models.Model):
    if TYPE_CHECKING:
        objects: ClassVar[models.Manager]

    scope = models.ForeignKey(InvestmentScope, on_delete=models.CASCADE, related_name="profiles")
    owner_user_id = models.BigIntegerField(db_index=True)
    tax_year = models.PositiveSmallIntegerField(null=True, blank=True)
    residency = models.CharField(max_length=2, blank=True, default="")
    fullness = models.CharField(max_length=32, blank=True, default="")
    fields = models.JSONField(default=dict, blank=True)
    revision = models.PositiveIntegerField(default=1)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        constraints = [models.UniqueConstraint(fields=("scope", "owner_user_id"), name="uniq_investment_profile_owner")]


class InvestmentArtifact(models.Model):
    if TYPE_CHECKING:
        objects: ClassVar[models.Manager]

    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    owner_tg_user_id = models.BigIntegerField(db_index=True)
    family_id = models.BigIntegerField(null=True, blank=True, db_index=True)
    portfolio = models.ForeignKey(InvestmentScope, null=True, blank=True, on_delete=models.CASCADE, related_name="artifacts")
    filename = models.CharField(max_length=255)
    content_type = models.CharField(max_length=255)
    content = models.BinaryField()
    expires_at = models.DateTimeField()
    deleted_at = models.DateTimeField(null=True, blank=True)
    snapshot = models.JSONField(default=dict, blank=True)
    policy_version = models.CharField(max_length=64)
    private = models.BooleanField(default=True)
    created_at = models.DateTimeField(default=timezone.now)


class ImportBatch(models.Model):
    if TYPE_CHECKING:
        objects: ClassVar[models.Manager]

    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    scope = models.ForeignKey(InvestmentScope, on_delete=models.CASCADE, related_name="import_batches")
    actor_user_id = models.BigIntegerField(db_index=True)
    digest = models.CharField(max_length=64)
    status = models.CharField(max_length=16, default="committed")
    row_ids = models.JSONField(default=list)
    raw_source = models.JSONField(default=dict, blank=True)
    rates = models.JSONField(default=list, blank=True)
    effects = models.JSONField(default=dict, blank=True)
    undo = models.JSONField(default=dict, blank=True)
    created_at = models.DateTimeField(default=timezone.now)


class InvestmentReportJob(models.Model):
    """Durable owner-bound work; duplicate deliveries are fenced by a lease."""
    if TYPE_CHECKING:
        objects: ClassVar[models.Manager]

    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    owner_tg_user_id = models.BigIntegerField(db_index=True)
    actor_created_at = models.DateTimeField()
    family_id = models.BigIntegerField(null=True, blank=True, db_index=True)
    request_key = models.CharField(max_length=128)
    digest = models.CharField(max_length=64)
    payload = models.JSONField()
    status = models.CharField(max_length=16, default="queued", db_index=True)
    progress = models.PositiveSmallIntegerField(default=0)
    error_code = models.CharField(max_length=64, blank=True, default="")
    attempts = models.PositiveIntegerField(default=0)
    lease_token = models.UUIDField(null=True, blank=True)
    lease_expires_at = models.DateTimeField(null=True, blank=True)
    artifact = models.ForeignKey(InvestmentArtifact, null=True, blank=True, on_delete=models.SET_NULL, related_name="jobs")
    expires_at = models.DateTimeField()
    created_at = models.DateTimeField(default=timezone.now)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        constraints = [models.UniqueConstraint(fields=("owner_tg_user_id", "request_key"), name="uniq_investment_report_request")]
