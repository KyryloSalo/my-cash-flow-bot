from __future__ import annotations

import hashlib
import json
import uuid
from decimal import Decimal
from typing import Any

from django.conf import settings
from django.db import transaction
from django.utils import timezone

from miniapp.funnel import FunnelValidationError, record_server_event
from miniapp.models import AcquisitionSession
from subscriptions.models import BillingConsent, Payment
from users.models import TelegramUser, UserAdminState


COURSE_OFFER_ID = "askills_course_90d"


def checkout_kind(access):
    history = any(access.get(k) for k in ("subscription_status", "expires_at", "next_charge_at", "grace_expires_at"))
    if history and access.get("access_scope") == "paywall" and access.get("billing_access_mode") in ("read_only", "blocked"):
        return "recovery"
    if access.get("partner_trial"):
        return "bind"
    return "rebind" if history or access.get("has_card") else "bind"


def checkout_snapshot(access):
    """Values displayed before confirmation. Resolve them again under the user lock."""
    kind = checkout_kind(access)
    partner = kind == "bind" and bool(access.get("partner_trial"))
    trial = access.get("trial_days") if partner else access.get("promo_trial_days") or access.get("trial_days")
    return {
        "kind": kind, "currency": "UAH", "partner": partner,
        "trial_days": max(1, int(trial or 30)) if kind == "bind" else 0,
        "now_minor": int(settings.MONO_RENEWAL_AMOUNT if kind == "recovery" else settings.MONO_BIND_AMOUNT),
        "renewal_minor": int(settings.MONO_RENEWAL_AMOUNT),
        "period_days": int(settings.MONO_RENEWAL_PERIOD_DAYS),
        "autorenew": bool(access.get("auto_renew_enabled") and access.get("next_charge_at"))
                     if kind == "rebind" else not partner,
        "scheduled": access.get("next_charge_at") if kind == "rebind" else None,
    }


def build_server_consent_terms(*, trial_days: int, copy_locale: str, partner_offer_id: str = "",
                               checkout: str = "bind") -> dict[str, Any]:
    normalized_trial_days = max(1, int(trial_days or 0)) if partner_offer_id else max(1, min(int(trial_days or 0), 365))
    locale = str(copy_locale or "uk").strip().lower()
    if locale not in {"uk", "en"}:
        locale = "uk"
    terms = {
        "offer_id": partner_offer_id or str(
            getattr(settings, "PWA_BILLING_OFFER_ID", "organic_30d_1uah_199uah")
            or "organic_30d_1uah_199uah"
        ),
        "offer_version": str(getattr(settings, "PWA_BILLING_OFFER_VERSION", "2") or "2"),
        "bind_amount_minor": int(settings.MONO_BIND_AMOUNT),
        "currency": "UAH",
        "trial_days": normalized_trial_days,
        "renewal_amount_minor": int(settings.MONO_RENEWAL_AMOUNT),
        "renewal_period_days": int(settings.MONO_RENEWAL_PERIOD_DAYS),
        "renewal_anchor": "disabled" if partner_offer_id else "payment_success",
        "first_renewal_at": None,
        "terms_version": str(getattr(settings, "PWA_BILLING_TERMS_VERSION", "2026-12-29") or "2026-12-29"),
        "privacy_version": str(getattr(settings, "PWA_PRIVACY_VERSION", "2026-09") or "2026-09"),
        "copy_locale": locale,
    }
    if checkout == "recovery":
        terms.update(offer_id="recovery_30d_199uah", trial_days=0, bind_amount_minor=int(settings.MONO_RENEWAL_AMOUNT),
                     renewal_anchor="payment_success")
    elif checkout == "rebind":
        terms.update(offer_id="card_rebind", trial_days=0, renewal_anchor="existing_expiry")
    return terms


def activated_course_bonus(*, user: TelegramUser, subscription, has_card: bool) -> dict[str, object] | None:
    """Expose the gift only after the provider activated this course trial."""
    if not has_card or subscription is None or subscription.status != "trial" or subscription.trial_days != 90:
        return None
    if subscription.expires_at is None or subscription.expires_at <= timezone.now():
        return None
    consent = BillingConsent.objects.filter(
        user=user,
        offer_id=COURSE_OFFER_ID,
        trial_days=90,
        first_renewal_at__isnull=False,
        payment__user=user,
        payment__subscription=subscription,
        payment__kind=Payment.Kind.BIND,
        payment__status=Payment.Status.PAID,
    ).order_by("accepted_at", "pk").first()
    if consent is None:
        return None
    return {
        "id": str(consent.pk),
        "trial_days": 90,
        "course_name": "Фінансова грамотність",
        "platform": "askills.pro",
    }


def acquisition_consent_snapshot(acquisition: AcquisitionSession | None) -> dict[str, str]:
    if acquisition is None:
        return {}
    return {
        "funnel_version": acquisition.funnel_version,
        "landing_variant": acquisition.last_landing_variant,
        "utm_source": acquisition.utm_source,
        "utm_medium": acquisition.utm_medium,
        "utm_campaign": acquisition.utm_campaign,
        "referral_code": acquisition.referral_code,
        "platform": acquisition.platform,
        "container": acquisition.container,
    }


def _consent_hash(*, terms: dict[str, Any], acquisition_snapshot: dict[str, str]) -> str:
    serialized = json.dumps(
        {"terms": terms, "acquisition": acquisition_snapshot},
        ensure_ascii=True,
        separators=(",", ":"),
        sort_keys=True,
    )
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


@transaction.atomic
def accept_billing_consent(
    *,
    user: TelegramUser,
    acquisition: AcquisitionSession | None,
    idempotency_key: str,
    trial_days: int,
    copy_locale: str,
    checkout: str = "bind",
    displayed_checkout: dict | None = None,
) -> tuple[BillingConsent, bool]:
    try:
        parsed_key = uuid.UUID(str(idempotency_key or ""))
    except (ValueError, TypeError, AttributeError) as exc:
        raise FunnelValidationError("invalid_idempotency_key", "idempotency_key must be a UUID.") from exc
    from miniapp.partner_offers import partner_offer_for_user, pending_partner_trial_days

    partner_days = pending_partner_trial_days(user.tg_user_id)
    partner_offer = partner_offer_for_user(user=user) if partner_days else None
    terms = build_server_consent_terms(
        trial_days=partner_days or trial_days, copy_locale=copy_locale,
        partner_offer_id=partner_offer["offer_id"] if partner_offer else "", checkout=checkout,
    )
    pending_start = str(
        UserAdminState.objects.filter(telegram_user=user)
        .values_list("pending_start_payload", flat=True).first() or ""
    )
    if not partner_offer and terms["trial_days"] == 90 and (pending_start == "course" or pending_start.startswith("course_")):
        terms["offer_id"] = COURSE_OFFER_ID
    snapshot = acquisition_consent_snapshot(acquisition)
    if displayed_checkout is not None:
        snapshot["checkout"] = displayed_checkout
        if not displayed_checkout["autorenew"]:
            terms["renewal_anchor"] = "disabled"
        if (terms["trial_days"] != displayed_checkout["trial_days"]
                or terms["bind_amount_minor"] != displayed_checkout["now_minor"]
                or bool(partner_offer and checkout == "bind") != displayed_checkout["partner"]):
            raise FunnelValidationError("billing_terms_changed", "Refresh billing terms before payment.", status=409)
    payload_hash = _consent_hash(terms=terms, acquisition_snapshot=snapshot)
    consent, created = BillingConsent.objects.get_or_create(
        user=user,
        idempotency_key=parsed_key,
        defaults={
            "acquisition_session": acquisition,
            "acquisition_snapshot": snapshot,
            "payload_hash": payload_hash,
            **terms,
        },
    )
    if consent.payload_hash != payload_hash:
        raise FunnelValidationError(
            "idempotency_conflict",
            "The consent id was already used for another terms snapshot.",
            status=409,
        )
    if acquisition is not None:
        record_server_event(
            acquisition=acquisition,
            user=user,
            event_name="billing_consent_accepted",
            idempotency_key=f"consent:{consent.pk}",
            offer_variant=consent.offer_id,
        )
    return consent, created


@transaction.atomic
def attach_consent_payment(*, consent: BillingConsent, payment: Payment) -> BillingConsent:
    locked = BillingConsent.objects.select_for_update().get(pk=consent.pk)
    if int(locked.user_id) != int(payment.user_id):
        raise FunnelValidationError(
            "consent_user_mismatch",
            "Billing consent does not belong to this payment user.",
            status=409,
        )
    if locked.payment_id is not None and int(locked.payment_id) != int(payment.pk):
        raise FunnelValidationError(
            "consent_payment_conflict",
            "Billing consent is already bound to another payment.",
            status=409,
        )
    if locked.payment_id is None:
        if locked.bind_amount_minor != int(Decimal(str(payment.amount)) * 100) or locked.currency != payment.currency:
            raise FunnelValidationError("billing_amount_changed", "Refresh billing terms before payment.", status=409)
        locked.payment = payment
        locked.save(update_fields=["payment"])
        if locked.acquisition_session_id is not None:
            record_server_event(
                acquisition=locked.acquisition_session,
                user=locked.user,
                event_name="bind_invoice_created",
                idempotency_key=f"bind_invoice:{payment.pk}",
                offer_variant=locked.offer_id,
            )
    return locked


def get_billing_consent_for_user(*, consent_id: str, user: TelegramUser) -> BillingConsent:
    try:
        parsed_id = uuid.UUID(str(consent_id or ""))
    except (ValueError, TypeError, AttributeError) as exc:
        raise FunnelValidationError("invalid_consent_id", "consent_id must be a UUID.") from exc
    consent = BillingConsent.objects.filter(pk=parsed_id, user=user).first()
    if consent is None:
        raise FunnelValidationError("billing_consent_missing", "Billing consent was not found.", status=404)
    kind = {"card_rebind": "rebind", "recovery_30d_199uah": "recovery"}.get(consent.offer_id, "bind")
    current = build_server_consent_terms(trial_days=consent.trial_days, copy_locale=consent.copy_locale, checkout=kind)
    if not consent.payment_id and any(getattr(consent, key) != current[key] for key in (
        "terms_version", "offer_version", "renewal_amount_minor", "renewal_period_days",
        "currency", "bind_amount_minor",
    )):
        raise FunnelValidationError(
            "billing_terms_changed", "Умови змінилися. Оновіть сторінку й перевірте суму." if
            consent.copy_locale != "en" else "Terms changed. Refresh the page and check the amount.", status=409,
        )
    return consent


def attach_consent_to_payment_id(
    *,
    consent_id: str,
    user: TelegramUser,
    payment_id: int,
) -> BillingConsent:
    consent = get_billing_consent_for_user(consent_id=consent_id, user=user)
    payment = Payment.objects.filter(pk=payment_id, user=user).first()
    if payment is None:
        raise FunnelValidationError("billing_payment_missing", "Billing payment was not found.", status=404)
    return attach_consent_payment(consent=consent, payment=payment)


@transaction.atomic
def finalize_paid_consent(*, payment: Payment, first_renewal_at) -> int:
    updated = 0
    consents = list(
        BillingConsent.objects.select_for_update()
        .filter(payment=payment)
    )
    for consent in consents:
        if consent.first_renewal_at is None and first_renewal_at is not None:
            consent.first_renewal_at = first_renewal_at
            consent.save(update_fields=["first_renewal_at"])
        if consent.acquisition_session_id is not None:
            _event, created = record_server_event(
                acquisition=consent.acquisition_session,
                user=consent.user,
                event_name="payment_success",
                idempotency_key=f"payment:{payment.pk}:success",
                offer_variant=consent.offer_id,
            )
            updated += int(created)
    return updated
