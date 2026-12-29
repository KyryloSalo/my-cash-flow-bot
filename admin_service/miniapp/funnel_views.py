from __future__ import annotations

import json
import logging

from django.http import HttpRequest, JsonResponse
from django.middleware.csrf import get_token
from django.shortcuts import get_object_or_404, redirect
from django.views.decorators.cache import never_cache
from django.views.decorators.csrf import ensure_csrf_cookie
from django.views.decorators.http import require_GET, require_POST

from miniapp.auth import MiniAppSessionError, get_session_user
from miniapp.funnel import (
    FunnelValidationError,
    get_or_create_acquisition_session,
    ingest_client_event,
    link_acquisition_session,
    track_partner_link_click,
)
from miniapp.models import PartnerLink
from miniapp.partner_offers import public_partner_offer
from miniapp.services import resolve_access
from subscriptions.consent import accept_billing_consent, build_server_consent_terms, checkout_kind, checkout_snapshot

MAX_FUNNEL_EVENT_BODY_BYTES = 4096
logger = logging.getLogger(__name__)
ATTRIBUTION_QUERY_FIELDS = (
    "utm_source",
    "utm_medium",
    "utm_campaign",
    "utm_content",
    "utm_term",
    "referral_code",
    "landing_variant",
)


def _error_response(error: FunnelValidationError) -> JsonResponse:
    return JsonResponse(
        {"error": {"code": error.code, "message": str(error)}},
        status=error.status,
    )


@never_cache
@require_GET
def partner_link_redirect(request: HttpRequest, code: str):
    link = get_object_or_404(PartnerLink, code=code, is_active=True)
    try:
        track_partner_link_click(request, link=link)
    except Exception:
        logger.exception("Partner-link analytics persistence failed", extra={"partner_link_id": link.pk})
    return redirect(link.destination_path)


def _link_authenticated_request(request: HttpRequest) -> None:
    try:
        user = get_session_user(request)
    except MiniAppSessionError:
        return
    link_acquisition_session(request, user=user)


@never_cache
@ensure_csrf_cookie
@require_GET
def funnel_session(request: HttpRequest) -> JsonResponse:
    attribution = {
        field: request.GET.get(field)
        for field in ATTRIBUTION_QUERY_FIELDS
        if request.GET.get(field)
    }
    acquisition = get_or_create_acquisition_session(request, attribution=attribution)
    try:
        _link_authenticated_request(request)
    except FunnelValidationError as exc:
        return _error_response(exc)
    response = JsonResponse(
        {
            "ok": True,
            "funnel_version": acquisition.funnel_version,
            "landing_variant": acquisition.last_landing_variant,
            "platform": acquisition.platform,
            "container": acquisition.container,
            "csrf_token": get_token(request),
            "partner_offer": public_partner_offer(acquisition=acquisition),
        }
    )
    response["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0, private"
    response["Vary"] = "Cookie"
    return response


@never_cache
@require_POST
def funnel_event(request: HttpRequest) -> JsonResponse:
    if request.content_type != "application/json":
        return _error_response(
            FunnelValidationError("invalid_content_type", "Use application/json.")
        )
    if len(request.body) > MAX_FUNNEL_EVENT_BODY_BYTES:
        return _error_response(
            FunnelValidationError("payload_too_large", "Funnel event payload is too large.", status=413)
        )
    try:
        payload = json.loads(request.body.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError):
        return _error_response(FunnelValidationError("invalid_json", "A valid JSON object is required."))
    try:
        _link_authenticated_request(request)
        _event, created = ingest_client_event(request, payload=payload)
    except FunnelValidationError as exc:
        return _error_response(exc)
    response = JsonResponse({"ok": True, "created": created})
    response["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0, private"
    return response


@never_cache
@require_POST
def billing_consent(request: HttpRequest) -> JsonResponse:
    if request.content_type != "application/json":
        return _error_response(FunnelValidationError("invalid_content_type", "Use application/json."))
    if len(request.body) > MAX_FUNNEL_EVENT_BODY_BYTES:
        return _error_response(
            FunnelValidationError("payload_too_large", "Billing consent payload is too large.", status=413)
        )
    try:
        payload = json.loads(request.body.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError):
        return _error_response(FunnelValidationError("invalid_json", "A valid JSON object is required."))
    if not isinstance(payload, dict) or set(payload) - {"accepted", "idempotency_key", "copy_locale", "terms_version", "checkout_terms"}:
        return _error_response(
            FunnelValidationError("invalid_payload", "Unsupported billing consent fields.")
        )
    if payload.get("accepted") is True and payload.get("terms_version") != build_server_consent_terms(
        trial_days=30, copy_locale="uk"
    )["terms_version"]:
        return _error_response(FunnelValidationError(
            "billing_terms_changed",
            "Terms changed. Refresh the page and check the amount." if payload.get("copy_locale") == "en"
            else "Умови змінилися. Оновіть сторінку й перевірте суму.", status=409,
        ))
    if payload.get("accepted") is not True:
        return _error_response(
            FunnelValidationError("consent_required", "Explicit billing consent is required.")
        )
    try:
        user = get_session_user(request)
    except MiniAppSessionError as exc:
        return JsonResponse(
            {"error": {"code": "auth_required", "message": str(exc)}},
            status=401,
        )
    access = resolve_access(user)
    shown = payload.get("checkout_terms")
    if shown != checkout_snapshot(access):
        return _error_response(FunnelValidationError(
            "billing_terms_changed", "Refresh the page to review the current amount." if payload.get("copy_locale") == "en"
            else "Умови змінилися. Оновіть сторінку й перевірте суму.", status=409,
        ))
    if access.get("access_scope") == "family_full":
        return _error_response(FunnelValidationError("family_covered", "Family access is already covered.", status=409))
    trial_days = max(int(access.get("promo_trial_days") or access.get("trial_days") or 30), 1)
    try:
        acquisition = get_or_create_acquisition_session(request)
        acquisition = link_acquisition_session(request, user=user) or acquisition
        consent, created = accept_billing_consent(
            user=user,
            acquisition=acquisition,
            idempotency_key=str(payload.get("idempotency_key") or ""),
            trial_days=trial_days, checkout=checkout_kind(access), displayed_checkout=shown,
            copy_locale=str(payload.get("copy_locale") or getattr(user, "lang", "uk") or "uk"),
        )
    except FunnelValidationError as exc:
        return _error_response(exc)
    response = JsonResponse(
        {
            "ok": True,
            "created": created,
            "consent_id": str(consent.pk),
            "terms": {key: getattr(consent, key) for key in (
                "offer_id", "offer_version", "trial_days", "bind_amount_minor", "currency",
                "renewal_period_days", "renewal_amount_minor", "terms_version", "copy_locale",
                "privacy_version", "renewal_anchor", "first_renewal_at",
            )},
        }
    )
    response["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0, private"
    return response
