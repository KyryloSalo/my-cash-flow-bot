"""Use the ordinary PWA entitlement and a server-selected financial scope."""
from dataclasses import dataclass

from django.conf import settings
from django.http import JsonResponse
from django.utils.crypto import constant_time_compare, salted_hmac

from investments.portfolio_context import real_portfolio
from miniapp.auth import (
    BROWSER_AUTH_MODE, SESSION_AUTH_MODE_KEY, SESSION_RECORD_TOKEN_KEY,
    TELEGRAM_AUTH_MODE, MiniAppSessionError, get_session_user,
)
from miniapp.services import _resolve_finance_scope, resolve_access
from miniapp.telegram_oidc import TELEGRAM_OIDC_AUTH_MODE
from users.models import UserAdminState

CONTEXT_HEADER = "X-Vydno-Portfolio"


@dataclass(frozen=True)
class Portfolio:
    family_id: int | None
    stamp: str
    writable: bool


def enabled():
    return getattr(settings, "INVESTMENTS_REAL_ENABLED", False) is True


def resolve_portfolio(request, *, authorized=None):
    """The stamp is an anti-staleness check. It never grants access."""
    if not enabled() or request.session.get(SESSION_AUTH_MODE_KEY) not in (
        BROWSER_AUTH_MODE, TELEGRAM_AUTH_MODE, TELEGRAM_OIDC_AUTH_MODE,
    ):
        return None
    if authorized is None:
        try:
            actor = get_session_user(request)
        except MiniAppSessionError:
            return None
        access = resolve_access(actor)
    else:
        # Only passed by bootstrap and dashboard_entry after ordinary auth.
        actor, access = authorized
    mode = access.get("mode")
    if mode not in ("active", "grace_read_only"):
        return None
    if UserAdminState.objects.filter(telegram_user=actor, status=UserAdminState.Status.INACTIVE).exists():
        return None
    scope = _resolve_finance_scope(actor)
    family_id = scope.family_id if scope.is_family else None
    # Changing session, user generation, family or role invalidates mounted forms.
    signature = salted_hmac(
        "vydno.real-portfolio.v1",
        f"{request.session[SESSION_RECORD_TOKEN_KEY]}:{actor.pk}:{actor.created_at}:"
        f"{family_id}:{scope.role}:{mode}", algorithm="sha256",
    ).hexdigest()
    return Portfolio(family_id, signature, mode == "active")


def stale():
    return JsonResponse({"error": {"code": "portfolio_changed"}}, status=409)


def dispatch(request, handler_name, route_kwargs):
    from investments import views

    portfolio = resolve_portfolio(request)
    if portfolio is None:
        return JsonResponse({"error": {"code": "portfolio_denied"}}, status=403)
    # A normal download link can only fetch the empty, static CSV template.
    template = (handler_name == "export_data" and request.method == "GET"
                and request.GET.get("format") == "template")
    if not template and not constant_time_compare(request.headers.get(CONTEXT_HEADER, ""), portfolio.stamp):
        return stale()
    if request.method == "POST" and not portfolio.writable:
        return JsonResponse({"error": {"code": "read_only"}}, status=403)
    with real_portfolio(portfolio):
        response = getattr(views, handler_name)(request, **route_kwargs)
    # Exports and market reads can finish after a change of session or membership.
    if handler_name in ("state", "export_data", "prepare") and resolve_portfolio(request) != portfolio:
        return stale()
    return response
