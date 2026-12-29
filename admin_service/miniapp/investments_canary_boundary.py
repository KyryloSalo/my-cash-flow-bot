"""Explicit same-origin routes; never install a global middleware or worker.

The default is the private, server-owned demo namespace. Real portfolios
replace the demo on these routes only after explicit server-side activation.
"""
from contextlib import contextmanager
from urllib.parse import urlencode

from django.conf import settings
from django.http import HttpResponseNotAllowed, JsonResponse
from django.shortcuts import redirect, render
from django.urls import path, reverse
from django.utils.cache import patch_vary_headers
from django.views.decorators.csrf import ensure_csrf_cookie

from miniapp import real_portfolios
from miniapp.auth import MiniAppSessionError, get_session_user
from miniapp.investments_canary_access import authorized_canary_actor

# Exact signatures only. Async reports, artifacts and tax remain unavailable
# until their jobs/files have independently verified demo namespace isolation.
API_ROUTES = (
    ('binance/search/', 'binance_search', ('GET',)),
    ('yahoo/search/', 'yahoo_search', ('GET',)),
    ('yahoo/suggest/', 'yahoo_suggest', ('GET',)),
    ('yahoo/price/', 'yahoo_price', ('GET',)),
    ('binance/price/', 'binance_price', ('GET',)),
    ('trade-close/', 'trade_close', ('GET',)),
    ('state/', 'state', ('GET',)),
    ('prepare/', 'prepare', ('POST',)),
    ('commit/', 'commit', ('POST',)),
    ('rate/', 'historical_rate', ('GET',)),
    ('export/', 'export_data', ('GET',)),
    ('import/parse/', 'import_parse', ('POST',)),
    ('tax/', None, ('POST',)),
    ('report/', None, ('POST',)),
    ('report/jobs/', None, ('GET',)),
    ('report/jobs/<uuid:job_id>/', None, ('GET',)),
    ('files/<uuid:artifact_id>/', None, ('GET',)),
)


def _private_response(response):
    response['Cache-Control'] = 'private, no-store, no-cache, must-revalidate, max-age=0'
    response['Pragma'] = 'no-cache'
    response['Expires'] = '0'
    response['X-Robots-Tag'] = 'noindex, nofollow'
    patch_vary_headers(response, ['Cookie'])
    return response


@contextmanager
def _demo_context(actor_id):
    # Missing integration is a deployment blocker, never permission for real scope.
    try:
        from investments.demo import demo_context
    except ImportError:
        yield False
        return
    with demo_context(actor_id) as ready:
        yield ready is True


def dashboard_entry(request, user, access):
    if real_portfolios.enabled():
        portfolio = real_portfolios.resolve_portfolio(request, authorized=(user, access))
        if portfolio is None:
            return {}
        return {"investments_entry_url": reverse("miniapp:investments-canary"),
                "investments_context": portfolio.stamp}
    url = dashboard_entry_url(request, user)
    return {"investments_entry_url": url} if url else {}


def dashboard_entry_url(request, user):
    """Advertise navigation only; the destination still authorizes each request."""
    actor = authorized_canary_actor(request)
    if actor is not None and actor.pk == user.pk:
        with _demo_context(actor.pk) as ready:
            if ready:
                return reverse('miniapp:investments-canary')
    return None


@ensure_csrf_cookie
def _shell(request, portfolio=None):
    from miniapp.views import _render_app_shell

    # The inline view and the standalone entry pass exactly the same guards.
    context = {"investments_tax_internal_enabled": False,
               "portfolio_context": portfolio.stamp if portfolio else "",
               "portfolio_read_only": bool(portfolio and not portfolio.writable)}
    if request.headers.get('X-Vydno-View') == 'investment-screen':
        response = render(request, 'miniapp/_investments.html', context)
    else:
        response = _render_app_shell(request, 'miniapp/investments_canary.html',
                                     **context, investment_start=True)
    patch_vary_headers(response, ['X-Vydno-View'])
    return response


def _unavailable():
    return JsonResponse({'error': {'code': 'investments_canary_demo_unavailable'}}, status=503)


def shell(request):
    if request.method != 'GET':
        return _private_response(HttpResponseNotAllowed(['GET']))
    if real_portfolios.enabled():
        portfolio = real_portfolios.resolve_portfolio(request)
        if portfolio is not None:
            return _private_response(_shell(request, portfolio))
    else:
        actor = authorized_canary_actor(request)
        if actor is not None:
            with _demo_context(actor.pk) as ready:
                if ready:
                    return _private_response(_shell(request))
    if real_portfolios.enabled() or getattr(settings, 'INVESTMENTS_CANARY_ENABLED', False) is True:
        try:
            get_session_user(request)
        except MiniAppSessionError:
            from miniapp.views import _browser_login_handoff_response

            # Store only the canonical destination in the ordinary OIDC flow.
            # The callback returns here and the same server-side gate runs again.
            query = urlencode({'next': reverse('miniapp:investments-canary')})
            login_url = f"{reverse('miniapp:telegram-oidc-start')}?{query}"
            return _private_response(
                _browser_login_handoff_response(request, login_url, telegram_confirmation=True)
            )
    return _private_response(redirect('miniapp:index'))


def _api_view(handler_name, methods):
    def endpoint(request, **route_kwargs):
        if real_portfolios.enabled():
            if request.method not in methods:
                return _private_response(HttpResponseNotAllowed(methods))
            if handler_name is None:
                return _private_response(_unavailable())
            return _private_response(real_portfolios.dispatch(request, handler_name, route_kwargs))
        # An open real tab must never submit into the demo after rollback.
        if real_portfolios.CONTEXT_HEADER in request.headers:
            return _private_response(real_portfolios.stale())
        if authorized_canary_actor(request) is None:
            return _private_response(JsonResponse({'error': {'code': 'investments_canary_denied'}}, status=403))
        if request.method not in methods:
            return _private_response(HttpResponseNotAllowed(methods))
        if handler_name is None:
            return _private_response(_unavailable())
        actor = authorized_canary_actor(request)
        # Check again because a revocation or kill switch may race authorization.
        if actor is None:
            return _private_response(JsonResponse({'error': {'code': 'investments_canary_denied'}}, status=403))
        with _demo_context(actor.pk) as ready:
            if not ready:
                return _private_response(_unavailable())
            from investments import views
            response = getattr(views, handler_name)(request, **route_kwargs)
            # Streaming iterators must not outlive the namespace binding.
            if response.streaming:
                response.close()
                return _private_response(_unavailable())
            return _private_response(response)
    endpoint.__name__ = 'canary_' + (handler_name or 'unavailable')
    return endpoint


def api_urlpatterns():
    names = {
        'report/jobs/<uuid:job_id>/': 'report-job',
        'files/<uuid:artifact_id>/': 'artifact',
    }
    return [path(route, _api_view(handler, methods),
                 name='investment-' + names.get(route, route.rstrip('/').replace('/', '-')))
            for route, handler, methods in API_ROUTES]
