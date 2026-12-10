"""Authorization for the private investments preview, separate from billing canary."""
from __future__ import annotations

import hashlib

from django.conf import settings
from django.http import HttpRequest
from django.utils import timezone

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


def authorized_canary_actor(request: HttpRequest) -> TelegramUser | None:
    """Return the verified actor, not a portfolio owner selected by the client."""
    if getattr(settings, 'INVESTMENTS_CANARY_ENABLED', False) is not True:
        return None
    cohort = getattr(settings, 'INVESTMENTS_CANARY_TELEGRAM_IDS', ())
    if not isinstance(cohort, (list, tuple)) or len(cohort) != 2:
        return None
    if any(type(value) is not int or not (0 < value < 2**63) for value in cohort) or cohort[0] == cohort[1]:
        return None
    auth_mode = request.session.get(SESSION_AUTH_MODE_KEY)
    if auth_mode not in (TELEGRAM_AUTH_MODE, BROWSER_AUTH_MODE, TELEGRAM_OIDC_AUTH_MODE):
        return None
    try:
        actor_id = get_session_tg_user_id(request)
    except MiniAppSessionError:
        return None
    if actor_id not in cohort:
        return None
    token = request.session.get(SESSION_RECORD_TOKEN_KEY)
    if not isinstance(token, str) or not token:
        return None
    bound_sessions = (
        UserAuthSession.objects.select_related('telegram_user')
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
    bound_session = bound_sessions.first()
    return bound_session.telegram_user if bound_session is not None else None
