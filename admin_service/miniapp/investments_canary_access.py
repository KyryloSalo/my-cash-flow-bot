"""Authorization for the private investments preview, separate from billing canary."""
from __future__ import annotations

import hashlib

from django.conf import settings
from django.http import HttpRequest
from django.utils import timezone
from django.utils.crypto import constant_time_compare

from miniapp.auth import (
    BROWSER_AUTH_MODE,
    TELEGRAM_AUTH_MODE,
    SESSION_AUTH_MODE_KEY,
    SESSION_RECORD_TOKEN_KEY,
    MiniAppSessionError,
    get_session_tg_user_id,
)
from miniapp.telegram_oidc import TELEGRAM_OIDC_AUTH_MODE
from users.models import TelegramUser, UserAdminState, UserAuthIdentity, UserAuthSession
from investments.canary_identity import identity_seal


def configured_canary_ids() -> tuple[int, ...]:
    cohort = getattr(settings, 'INVESTMENTS_CANARY_TELEGRAM_IDS', ())
    if not isinstance(cohort, (list, tuple)) or len(cohort) not in (1, 2):
        return ()
    if any(type(value) is not int or not (0 < value < 2**63) for value in cohort):
        return ()
    return tuple(cohort) if len(set(cohort)) == len(cohort) else ()


def authorized_canary_actor(request: HttpRequest) -> TelegramUser | None:
    """Return the verified actor, not a portfolio owner selected by the client."""
    if getattr(settings, 'INVESTMENTS_CANARY_ACTIVATION_DISABLED', False):
        return None
    cohort = configured_canary_ids() if getattr(settings, 'INVESTMENTS_CANARY_ENABLED', False) is True else ()
    auth_mode = request.session.get(SESSION_AUTH_MODE_KEY)
    if auth_mode not in (TELEGRAM_AUTH_MODE, BROWSER_AUTH_MODE, TELEGRAM_OIDC_AUTH_MODE):
        return None
    try:
        actor_id = get_session_tg_user_id(request)
    except MiniAppSessionError:
        return None
    configured = actor_id in cohort
    if not configured and auth_mode != TELEGRAM_OIDC_AUTH_MODE:
        return None
    token = request.session.get(SESSION_RECORD_TOKEN_KEY)
    if not isinstance(token, str) or not token:
        return None
    bound_sessions = (
        UserAuthSession.objects.select_related('telegram_user', 'identity')
        .filter(
            token_hash=hashlib.sha256(token.encode('utf-8')).hexdigest(),
            telegram_user_id=actor_id,
            auth_mode=auth_mode,
            revoked_at__isnull=True,
            expires_at__gt=timezone.now(),
        )
        .exclude(telegram_user__admin_state__is_blocked=True)
        .exclude(telegram_user__admin_state__status__in=(UserAdminState.Status.BANNED, UserAdminState.Status.INACTIVE))
    )
    if auth_mode == TELEGRAM_OIDC_AUTH_MODE:
        bound_sessions = bound_sessions.filter(
            identity__telegram_user_id=actor_id,
            identity__provider=UserAuthIdentity.Provider.TELEGRAM_OIDC,
        ).exclude(identity__subject='')
    if not configured:
        bound_sessions = bound_sessions.filter(telegram_user__admin_state__is_blocked=False)
    bound_session = bound_sessions.first()
    if bound_session is None:
        return None
    if not configured:
        from investments.models import InvestmentCanaryActivation

        seal = InvestmentCanaryActivation.objects.filter(
            identity_id=bound_session.identity_id, scope__owner_user_id=actor_id,
            scope__is_demo=True, scope__family_id__isnull=True,
        ).values_list('identity_seal', flat=True).first()
        if not seal or not constant_time_compare(seal, identity_seal(bound_session.identity)):
            return None
    return bound_session.telegram_user
