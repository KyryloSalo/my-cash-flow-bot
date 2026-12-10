from __future__ import annotations

import uuid
from datetime import time

from django.conf import settings
from django.core.validators import MaxValueValidator, MinValueValidator, RegexValidator
from django.db import models

from users.models import TelegramUser


class YahooQuoteCache(models.Model):
    symbol = models.CharField(max_length=15, unique=True)
    price = models.DecimalField(max_digits=24, decimal_places=8)
    currency = models.CharField(max_length=3)
    as_of = models.DateTimeField()
    fetched_at = models.DateTimeField()

    class Meta:
        db_table = "miniapp_yahoo_quote_cache"
        ordering = ("symbol",)


class BrowserLoginTokenUse(models.Model):
    purpose = models.CharField(max_length=64, default="ordinary_browser_login", db_index=True)
    token_hash = models.CharField(max_length=64, unique=True)
    tg_user_id = models.BigIntegerField(db_index=True)
    expires_at = models.DateTimeField(db_index=True)
    used_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "miniapp_browser_login_token_uses"
        verbose_name = "Mini App browser login token use"
        verbose_name_plural = "Mini App browser login token uses"
        ordering = ("-used_at",)

    def __str__(self) -> str:
        return f"{self.tg_user_id}:{self.used_at:%Y-%m-%d %H:%M:%S}"


class WriteReceipt(models.Model):
    tg_user_id = models.BigIntegerField(db_index=True)
    operation = models.CharField(max_length=64)
    idempotency_key = models.CharField(max_length=128)
    draft_id = models.CharField(max_length=128)
    status = models.CharField(max_length=32, default="pending")
    result = models.JSONField(default=dict, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "miniapp_write_receipts"
        constraints = [
            models.UniqueConstraint(
                fields=("tg_user_id", "operation", "idempotency_key"),
                name="miniapp_write_receipt_key_unique",
            ),
        ]
        ordering = ("-updated_at",)

    def __str__(self) -> str:
        return f"{self.tg_user_id}:{self.operation}:{self.status}"


class DraftAction(models.Model):
    """Durable reviewed intent; session snapshots cannot reopen its state."""

    tg_user_id = models.BigIntegerField(db_index=True)
    draft_id = models.CharField(max_length=128)
    operation = models.CharField(max_length=64)
    payload_hash = models.CharField(max_length=64)
    status = models.CharField(max_length=32, default="draft")
    result = models.JSONField(default=dict, blank=True)
    expires_at = models.DateTimeField()
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "miniapp_draft_actions"
        constraints = [
            models.UniqueConstraint(
                fields=("tg_user_id", "draft_id"),
                name="miniapp_draft_action_unique",
            ),
        ]


class CaptureConnection(models.Model):
    tg_user_id = models.BigIntegerField(db_index=True)
    platform = models.CharField(max_length=40)
    status = models.CharField(max_length=24, default="pending")
    credential_hash = models.CharField(max_length=128)
    credential_issued_at = models.DateTimeField(auto_now_add=True)
    last_received_at = models.DateTimeField(blank=True, null=True)
    revoked_at = models.DateTimeField(blank=True, null=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "miniapp_capture_connections"


class CaptureEvent(models.Model):
    connection = models.ForeignKey(CaptureConnection, on_delete=models.CASCADE, related_name="events")
    tg_user_id = models.BigIntegerField(db_index=True)
    event_id = models.UUIDField()
    source = models.CharField(max_length=48)
    bank = models.CharField(max_length=32)
    observed_at = models.DateTimeField()
    occurred_at = models.DateTimeField(blank=True, null=True)
    amount = models.DecimalField(max_digits=18, decimal_places=2, blank=True, null=True)
    currency = models.CharField(max_length=3, blank=True, null=True)
    merchant = models.CharField(max_length=160, blank=True, null=True)
    operation_hint = models.CharField(max_length=16)
    parser_version = models.CharField(max_length=64)
    payload = models.JSONField(default=dict)
    payload_fingerprint = models.CharField(max_length=64)
    status = models.CharField(max_length=24, default="pending")
    source_revision = models.PositiveIntegerField(default=1)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)
    draft_id = models.CharField(max_length=128, blank=True, null=True, unique=True)
    draft_payload = models.JSONField(default=dict, blank=True)

    class Meta:
        db_table = "miniapp_capture_events"
        constraints = [models.UniqueConstraint(fields=("connection", "event_id"), name="miniapp_capture_event_unique")]


class InstallNudgeState(models.Model):
    """Persistent Home Screen install campaign state shared with the Telegram bot."""

    tg_user_id = models.BigIntegerField(unique=True, db_index=True)
    prompt_count = models.PositiveSmallIntegerField(default=0)
    telegram_reminder_count = models.PositiveSmallIntegerField(default=0)
    next_prompt_at = models.DateTimeField(blank=True, null=True)
    next_telegram_reminder_at = models.DateTimeField(blank=True, null=True)
    last_prompted_at = models.DateTimeField(blank=True, null=True)
    last_telegram_reminder_at = models.DateTimeField(blank=True, null=True)
    manual_confirmed_at = models.DateTimeField(blank=True, null=True)
    installed_at = models.DateTimeField(blank=True, null=True)
    installed_platform = models.CharField(max_length=24, blank=True, default="")
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "miniapp_install_nudge_states"
        ordering = ("-updated_at",)

    def __str__(self) -> str:
        return f"{self.tg_user_id}:prompts={self.prompt_count}:installed={bool(self.installed_at)}"


class InstallNudgeDeviceState(models.Model):
    """Per-device install education state; raw client device identifiers are never stored."""

    tg_user_id = models.BigIntegerField(db_index=True)
    device_hash = models.CharField(max_length=64)
    platform = models.CharField(max_length=24, blank=True, default="")
    prompt_count = models.PositiveSmallIntegerField(default=0)
    next_prompt_at = models.DateTimeField(blank=True, null=True)
    last_prompted_at = models.DateTimeField(blank=True, null=True)
    manual_confirmed_at = models.DateTimeField(blank=True, null=True)
    installed_at = models.DateTimeField(blank=True, null=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "miniapp_install_nudge_device_states"
        ordering = ("-updated_at",)
        constraints = [
            models.UniqueConstraint(
                fields=("tg_user_id", "device_hash"),
                name="miniapp_install_device_unique",
            ),
        ]

    def __str__(self) -> str:
        return f"{self.tg_user_id}:{self.platform}:installed={bool(self.installed_at)}"


class WebPushSubscription(models.Model):
    """One browser push endpoint for an installed or browser-hosted PWA."""

    tg_user_id = models.BigIntegerField(db_index=True)
    endpoint = models.TextField(unique=True)
    p256dh = models.TextField()
    auth = models.TextField()
    platform = models.CharField(max_length=24, blank=True, default="")
    device_label = models.CharField(max_length=120, blank=True, default="")
    user_agent = models.TextField(blank=True, default="")
    is_active = models.BooleanField(default=True, db_index=True)
    failure_count = models.PositiveSmallIntegerField(default=0)
    last_success_at = models.DateTimeField(blank=True, null=True)
    last_failure_at = models.DateTimeField(blank=True, null=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "miniapp_web_push_subscriptions"
        ordering = ("-updated_at",)
        indexes = [models.Index(fields=("tg_user_id", "is_active"), name="miniapp_push_user_active_idx")]

    def __str__(self) -> str:
        return f"{self.tg_user_id}:{self.platform}:{'active' if self.is_active else 'inactive'}"


class NotificationPreference(models.Model):
    """User-facing notification choices shared by every PWA device."""

    tg_user_id = models.BigIntegerField(unique=True, db_index=True)
    master_enabled = models.BooleanField(default=True)
    billing_enabled = models.BooleanField(default=True)
    daily_expenses_enabled = models.BooleanField(default=True)
    savings_enabled = models.BooleanField(default=True)
    debts_enabled = models.BooleanField(default=True)
    family_enabled = models.BooleanField(default=True)
    weekly_summary_enabled = models.BooleanField(default=False)
    show_sensitive_details = models.BooleanField(default=False)
    quiet_hours_enabled = models.BooleanField(default=True)
    quiet_hours_start = models.TimeField(default=time(22, 0))
    quiet_hours_end = models.TimeField(default=time(8, 0))
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "miniapp_notification_preferences"
        ordering = ("tg_user_id",)

    def __str__(self) -> str:
        return f"{self.tg_user_id}:{'on' if self.master_enabled else 'off'}"


class AppNotification(models.Model):
    class Status(models.TextChoices):
        UNREAD = "unread", "Unread"
        READ = "read", "Read"
        RESOLVED = "resolved", "Resolved"
        DISMISSED = "dismissed", "Dismissed"

    tg_user_id = models.BigIntegerField(db_index=True)
    event_type = models.CharField(max_length=64, db_index=True)
    category = models.CharField(max_length=24, db_index=True)
    idempotency_key = models.CharField(max_length=160)
    title = models.CharField(max_length=160)
    body = models.TextField()
    target_url = models.TextField(default="/app/")
    payload = models.JSONField(default=dict, blank=True)
    requires_action = models.BooleanField(default=False)
    contributes_to_badge = models.BooleanField(default=True)
    status = models.CharField(max_length=16, choices=Status.choices, default=Status.UNREAD, db_index=True)
    read_at = models.DateTimeField(blank=True, null=True)
    resolved_at = models.DateTimeField(blank=True, null=True)
    expires_at = models.DateTimeField(blank=True, null=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "miniapp_app_notifications"
        ordering = ("-created_at", "-id")
        constraints = [
            models.UniqueConstraint(
                fields=("tg_user_id", "idempotency_key"),
                name="miniapp_notification_user_key_unique",
            )
        ]
        indexes = [
            models.Index(fields=("tg_user_id", "status", "created_at"), name="miniapp_notice_inbox_idx"),
        ]

    def __str__(self) -> str:
        return f"{self.tg_user_id}:{self.event_type}:{self.status}"


class PushDelivery(models.Model):
    class Status(models.TextChoices):
        PENDING = "pending", "Pending"
        SENT = "sent", "Sent"
        FAILED = "failed", "Failed"
        GONE = "gone", "Gone"

    notification = models.ForeignKey(AppNotification, on_delete=models.CASCADE, related_name="deliveries")
    subscription = models.ForeignKey(WebPushSubscription, on_delete=models.CASCADE, related_name="deliveries")
    status = models.CharField(max_length=16, choices=Status.choices, default=Status.PENDING)
    response_code = models.IntegerField(blank=True, null=True)
    error = models.TextField(blank=True, default="")
    sent_at = models.DateTimeField(blank=True, null=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "miniapp_push_deliveries"
        constraints = [
            models.UniqueConstraint(
                fields=("notification", "subscription"),
                name="miniapp_push_delivery_unique",
            )
        ]

    def __str__(self) -> str:
        return f"{self.notification_id}:{self.subscription_id}:{self.status}"


class DailyExpenseReminderSetting(models.Model):
    """Shared bot setting; the bot owns table creation and scheduled delivery."""

    user = models.OneToOneField(
        TelegramUser,
        on_delete=models.DO_NOTHING,
        to_field="tg_user_id",
        db_column="tg_user_id",
        related_name="+",
    )
    mode = models.CharField(max_length=16, default="daily")
    reminder_hour = models.IntegerField(default=21)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        managed = False
        db_table = "daily_expense_reminder_settings"
        verbose_name = "Daily expense reminder setting"
        verbose_name_plural = "Daily expense reminder settings"

    def __str__(self) -> str:
        return f"{self.user_id}:{self.mode}@{self.reminder_hour}"


class SavingPromptSetting(models.Model):
    """Shared bot setting for post-income saving prompts."""

    user = models.OneToOneField(
        TelegramUser,
        on_delete=models.DO_NOTHING,
        to_field="tg_user_id",
        db_column="tg_user_id",
        related_name="+",
    )
    enabled = models.BooleanField(default=True)
    default_percent = models.DecimalField(max_digits=5, decimal_places=2, default=10)
    secondary_percent = models.DecimalField(max_digits=5, decimal_places=2, blank=True, null=True)
    default_target_account_id = models.BigIntegerField(blank=True, null=True)
    ask_after_income = models.BooleanField(default=True)
    ask_only_for_salary = models.BooleanField(default=False)
    min_income_amount = models.DecimalField(max_digits=18, decimal_places=2, blank=True, null=True)
    reminder_enabled = models.BooleanField(default=True)
    default_reminder_delay = models.TextField(blank=True, null=True)
    playful_tone_enabled = models.BooleanField(default=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        managed = False
        db_table = "saving_prompt_settings"
        verbose_name = "Saving prompt setting"
        verbose_name_plural = "Saving prompt settings"

    def __str__(self) -> str:
        return f"{self.user_id}:{self.default_percent}%"


class AiTransactionDraft(models.Model):
    """Runtime-owned pending draft, including optional billing expense prompts."""

    id = models.BigAutoField(primary_key=True)
    tg_user_id = models.BigIntegerField(db_index=True)
    source = models.TextField()
    telegram_file_unique_id = models.TextField(blank=True, null=True)
    status = models.TextField(default="pending")
    transaction_date = models.DateField(blank=True, null=True)
    tx_type = models.TextField(blank=True, null=True)
    amount = models.DecimalField(max_digits=18, decimal_places=2, blank=True, null=True)
    currency = models.TextField(blank=True, null=True)
    account_id = models.BigIntegerField(blank=True, null=True)
    category_id = models.BigIntegerField(blank=True, null=True)
    comment = models.TextField(blank=True, null=True)
    confidence = models.DecimalField(max_digits=5, decimal_places=4, blank=True, null=True)
    metadata = models.JSONField(default=dict, blank=True)
    created_at = models.DateTimeField()
    updated_at = models.DateTimeField()
    confirmed_at = models.DateTimeField(blank=True, null=True)
    cancelled_at = models.DateTimeField(blank=True, null=True)

    class Meta:
        managed = False
        db_table = "ai_transaction_drafts"
        ordering = ("-updated_at", "-id")

    def __str__(self) -> str:
        return f"{self.tg_user_id}:{self.source}:{self.status}"


def generate_partner_link_code() -> str:
    return uuid.uuid4().hex[:12]


tracking_dimension_validator = RegexValidator(
    regex=r"^[A-Za-z0-9][A-Za-z0-9._-]*$",
    message="Використовуйте лише латинські літери, цифри, крапку, _ або -.",
)


class PartnerLink(models.Model):
    class Destination(models.TextChoices):
        LANDING = "landing", "Лендінг"
        APP = "app", "Вебзастосунок"

    name = models.CharField("Назва", max_length=160)
    code = models.CharField(
        "Хеш / код посилання",
        max_length=64,
        unique=True,
        default=generate_partner_link_code,
        help_text="Можна вказати власний хеш вручну. Саме це значення буде в адресі посилання; після створення воно незмінне.",
        validators=[
            RegexValidator(
                regex=r"^[a-z0-9][a-z0-9_-]{2,63}$",
                message="Використовуйте 3–64 малих латинських літери, цифри, _ або -.",
            )
        ],
    )
    destination = models.CharField(
        "Куди вести",
        max_length=16,
        choices=Destination.choices,
        default=Destination.LANDING,
    )
    trial_days = models.PositiveIntegerField(
        "Безкоштовні дні",
        blank=True,
        null=True,
        validators=[MinValueValidator(1), MaxValueValidator(365000)],
        help_text="Власна кількість днів для нових реєстрацій, наприклад 51. Допустимо 1–365000 днів.",
    )
    utm_source = models.CharField(
        "Джерело (utm_source)",
        max_length=128,
        validators=[tracking_dimension_validator],
    )
    utm_medium = models.CharField(
        "Канал (utm_medium)",
        max_length=128,
        blank=True,
        default="",
        validators=[tracking_dimension_validator],
    )
    utm_campaign = models.CharField(
        "Кампанія (utm_campaign)",
        max_length=128,
        blank=True,
        default="",
        validators=[tracking_dimension_validator],
    )
    utm_content = models.CharField(
        "Креатив (utm_content)",
        max_length=128,
        blank=True,
        default="",
        validators=[tracking_dimension_validator],
    )
    utm_term = models.CharField(
        "Ключ / сегмент (utm_term)",
        max_length=128,
        blank=True,
        default="",
        validators=[tracking_dimension_validator],
    )
    notes = models.TextField("Нотатки", blank=True, default="")
    is_active = models.BooleanField("Активне", default=True, db_index=True)
    created_at = models.DateTimeField("Створено", auto_now_add=True)
    updated_at = models.DateTimeField("Оновлено", auto_now=True)

    class Meta:
        db_table = "partner_links"
        ordering = ("-created_at",)
        verbose_name = "партнерське посилання"
        verbose_name_plural = "партнерські посилання"

    def __str__(self) -> str:
        return f"{self.name} ({self.code})"

    @property
    def destination_path(self) -> str:
        if self.destination == self.Destination.APP:
            return "/app/"
        return "/"

    @property
    def public_url(self) -> str:
        return f"https://{settings.DOMAIN}/app/r/{self.code}"


class DurableRegistrationAttribution(models.Model):
    user = models.OneToOneField(TelegramUser, on_delete=models.CASCADE, to_field="tg_user_id", db_column="telegram_user_id", related_name="durable_registration_attribution")
    partner_link = models.ForeignKey(PartnerLink, on_delete=models.SET_NULL, null=True, blank=True, related_name="durable_registrations")
    registered_at = models.DateTimeField()
    source_event_id = models.BigIntegerField(null=True, blank=True, unique=True)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "durable_registration_attributions"
        indexes = [models.Index(fields=("registered_at", "partner_link"), name="dur_reg_registered_link_idx")]


class AcquisitionSession(models.Model):
    class AutomationStatus(models.TextChoices):
        UNKNOWN = "unknown", "Unknown"
        VERIFIED_HUMAN = "verified_human", "Verified human"
        AUTOMATED = "automated", "Automated"

    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    user = models.ForeignKey(
        TelegramUser,
        on_delete=models.SET_NULL,
        to_field="tg_user_id",
        db_column="telegram_user_id",
        related_name="acquisition_sessions",
        blank=True,
        null=True,
    )
    first_partner_link = models.ForeignKey(
        PartnerLink,
        on_delete=models.SET_NULL,
        related_name="first_touch_sessions",
        blank=True,
        null=True,
    )
    last_partner_link = models.ForeignKey(
        PartnerLink,
        on_delete=models.SET_NULL,
        related_name="last_touch_sessions",
        blank=True,
        null=True,
    )
    last_partner_link_clicked_at = models.DateTimeField(blank=True, null=True)
    partner_offer_snapshot = models.JSONField(blank=True, null=True, default=None)
    funnel_version = models.CharField(max_length=32, default="pwa_v1")
    first_landing_variant = models.CharField(max_length=64, blank=True, default="")
    last_landing_variant = models.CharField(max_length=64, blank=True, default="")
    utm_source = models.CharField(max_length=128, blank=True, default="")
    utm_medium = models.CharField(max_length=128, blank=True, default="")
    utm_campaign = models.CharField(max_length=128, blank=True, default="")
    utm_content = models.CharField(max_length=128, blank=True, default="")
    utm_term = models.CharField(max_length=128, blank=True, default="")
    referral_code = models.CharField(max_length=128, blank=True, default="")
    platform = models.CharField(max_length=16, blank=True, default="")
    container = models.CharField(max_length=16, blank=True, default="")
    device_class = models.CharField(max_length=16, blank=True, default="")
    automation_status = models.CharField(
        max_length=16,
        choices=AutomationStatus.choices,
        default=AutomationStatus.UNKNOWN,
        db_index=True,
    )
    canary_owned = models.BooleanField(default=False, db_index=True)
    linked_at = models.DateTimeField(blank=True, null=True)
    expires_at = models.DateTimeField(db_index=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "acquisition_sessions"
        ordering = ("-created_at",)
        indexes = [
            models.Index(fields=("user", "created_at"), name="acq_user_created_idx"),
            models.Index(fields=("automation_status", "created_at"), name="acq_auto_created_idx"),
            models.Index(fields=("first_partner_link", "created_at"), name="acq_first_link_time_idx"),
            models.Index(fields=("last_partner_link", "created_at"), name="acq_last_link_time_idx"),
        ]


class PartnerTrialClaim(models.Model):
    user = models.OneToOneField(TelegramUser, on_delete=models.CASCADE, to_field="tg_user_id", db_column="telegram_user_id", related_name="partner_trial_claim")
    partner_link = models.ForeignKey(PartnerLink, on_delete=models.SET_NULL, null=True, blank=True, related_name="trial_claims")
    offer_id = models.CharField(max_length=128)
    code = models.CharField(max_length=64)
    name = models.CharField(max_length=160)
    trial_days = models.PositiveIntegerField()
    claimed_at = models.DateTimeField(auto_now_add=True)
    activated_at = models.DateTimeField(blank=True, null=True, db_index=True)

    class Meta:
        db_table = "partner_trial_claims"


class PartnerLinkClick(models.Model):
    partner_link = models.ForeignKey(
        PartnerLink,
        on_delete=models.PROTECT,
        related_name="clicks",
    )
    acquisition_session = models.ForeignKey(
        AcquisitionSession,
        on_delete=models.CASCADE,
        related_name="partner_link_clicks",
    )
    clicked_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "partner_link_clicks"
        ordering = ("-clicked_at", "-id")
        indexes = [
            models.Index(fields=("partner_link", "clicked_at"), name="partner_click_link_time_idx"),
            models.Index(fields=("acquisition_session", "clicked_at"), name="partner_click_sess_time_idx"),
        ]


class FunnelEvent(models.Model):
    class Source(models.TextChoices):
        CLIENT = "client", "Client"
        SERVER = "server", "Server"

    acquisition_session = models.ForeignKey(
        AcquisitionSession,
        on_delete=models.CASCADE,
        related_name="events",
    )
    first_partner_link = models.ForeignKey(
        PartnerLink,
        on_delete=models.SET_NULL,
        related_name="first_touch_events",
        blank=True,
        null=True,
    )
    last_partner_link = models.ForeignKey(
        PartnerLink,
        on_delete=models.SET_NULL,
        related_name="last_touch_events",
        blank=True,
        null=True,
    )
    event_name = models.CharField(max_length=64, db_index=True)
    idempotency_key = models.CharField(max_length=160)
    payload_hash = models.CharField(max_length=64)
    source = models.CharField(max_length=16, choices=Source.choices)
    funnel_version = models.CharField(max_length=32, blank=True, default="")
    landing_variant = models.CharField(max_length=64, blank=True, default="")
    offer_variant = models.CharField(max_length=64, blank=True, default="")
    platform = models.CharField(max_length=16, blank=True, default="")
    container = models.CharField(max_length=16, blank=True, default="")
    outcome = models.CharField(max_length=64, blank=True, default="")
    placement = models.CharField(max_length=64, blank=True, default="")
    recorded_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "funnel_events"
        ordering = ("recorded_at", "id")
        constraints = [
            models.UniqueConstraint(
                fields=("acquisition_session", "idempotency_key"),
                name="funnel_event_session_key_unique",
            )
        ]
        indexes = [
            models.Index(fields=("event_name", "recorded_at"), name="funnel_name_time_idx"),
            models.Index(fields=("acquisition_session", "recorded_at"), name="funnel_session_time_idx"),
            models.Index(
                fields=("first_partner_link", "event_name", "recorded_at"),
                name="funnel_first_link_event_idx",
            ),
            models.Index(
                fields=("last_partner_link", "event_name", "recorded_at"),
                name="funnel_last_link_event_idx",
            ),
        ]

class RecognitionCaptureConfig(models.Model):
    enabled = models.BooleanField(default=False)
    all_images_enabled = models.BooleanField(default=False)
    cohort_ids = models.JSONField(default=list)
    expires_at = models.DateTimeField(null=True, blank=True)
    max_bytes_per_file = models.PositiveIntegerField(default=10 * 1024 * 1024)
    max_total_bytes = models.PositiveBigIntegerField(default=1024 * 1024 * 1024)
    storage_warning_at = models.DateTimeField(null=True, blank=True)
    storage_full_at = models.DateTimeField(null=True, blank=True)
    retention_days = models.PositiveIntegerField(default=7)
    updated_at = models.DateTimeField(auto_now=True)
    class Meta: db_table = 'miniapp_recognition_capture_config'

class RecognitionCapture(models.Model):
    attempt_id = models.CharField(max_length=128, db_index=True)
    user_id = models.BigIntegerField(db_index=True)
    source = models.CharField(max_length=16)
    raw_text = models.TextField(blank=True, default='')
    # Opaque private filename, never a public MEDIA_URL or a database blob.
    raw_media = models.CharField(max_length=64, blank=True, default='')
    raw_media_size = models.PositiveBigIntegerField(default=0)
    mime_type = models.CharField(max_length=80, blank=True, default='')
    provider = models.CharField(max_length=80, blank=True, default='')
    provider_result = models.JSONField(default=dict)
    normalized_result = models.JSONField(default=dict)
    correction = models.JSONField(null=True, blank=True)
    outcome = models.CharField(max_length=24, blank=True, default='')
    error_code = models.CharField(max_length=128, blank=True, default='')
    created_at = models.DateTimeField(auto_now_add=True, db_index=True)
    reviewed_at = models.DateTimeField(null=True, blank=True)
    class Meta: db_table = 'miniapp_recognition_captures'; ordering = ('-created_at',)
