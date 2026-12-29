"""PWA investment endpoints. Identity and access stay in the existing MiniApp."""
import json
from datetime import datetime

from django.conf import settings
from django.http import HttpResponse, JsonResponse
from django.views.decorators.cache import never_cache
from django.views.decorators.gzip import gzip_page
from django.views.decorators.http import require_GET, require_POST, require_http_methods

from miniapp.models import YahooQuoteCache
from miniapp.yahoo_quotes import YahooQuoteError, cached_yahoo_search, get_cached_quote, quote_retry_after, validate_symbol
from .demo import demo_selected
from .portfolio_context import capital_selected, real_selected, selected_portfolio

from .drafts import open_draft, seal_draft
from .money import DomainError, wire


def _services():
    from . import services
    return services


def _access(request, *, write=False):
    from miniapp.views import _authorized_user_or_blocked, _authorized_write_user_or_blocked
    result = (_authorized_write_user_or_blocked if write else _authorized_user_or_blocked)(request)
    return result[0] if isinstance(result, tuple) else result


def _family_scope(actor):
    """Resolve the active MiniApp family server-side; never trust request data."""
    if demo_selected():
        return None
    if real_selected():
        return selected_portfolio().family_id
    from miniapp.services import _resolve_finance_scope
    scope = _resolve_finance_scope(actor, refresh=True)
    return scope.family_id if scope.is_family else None


def _body(request):
    # Bound the stream explicitly: JSON import metadata can exceed Django's
    # default form-upload limit, but it must never be read without a cap.
    limit = 12 * 1024 * 1024
    body = request.read(limit + 1)
    if len(body) > limit:
        raise DomainError("request_too_large", "Split this import into smaller batches.")
    try:
        value = json.loads(body or b"{}")
    except (UnicodeDecodeError, ValueError) as exc:
        raise DomainError("invalid_request", "Expected a JSON object.") from exc
    if not isinstance(value, dict):
        raise DomainError("invalid_request", "Expected a JSON object.")
    return value


def _error(error):
    result = {"code": error.code, "message": str(error), "field": error.field}
    if capital_selected() and error.code == 'insufficient_cash':
        for key in ('shortfall', 'currency', 'date'):
            if hasattr(error, key):
                result[key] = getattr(error, key)
    return JsonResponse({"error": result}, status=400)


def _tax_unavailable():
    return JsonResponse({"error": {"code": "tax_coming_soon", "message": "Податки — Скоро"}}, status=404)


def _policy_for_request(year):
    from .policies import get_policy
    if type(year) is not int:
        raise DomainError("invalid_year", "Choose a supported tax year.")
    try:
        return get_policy(year)
    except ValueError as exc:
        raise DomainError("invalid_year", "Choose a supported tax year.") from exc


def _yahoo_lookup(actor, symbol):
    try:
        retry_after = quote_retry_after(actor.pk)
        if retry_after:
            return JsonResponse(
                {"error": {"code": "rate_limited", "message": "Quote request limit reached."}},
                status=429, headers={"Retry-After": str(retry_after)},
            )
        return get_cached_quote(validate_symbol(symbol), cache_model=YahooQuoteCache)
    except YahooQuoteError as exc:
        return JsonResponse({"error": {"code": "yahoo_unavailable", "message": str(exc)}}, status=503)


@never_cache
@require_GET
def yahoo_suggest(request):
    actor = _access(request)
    if isinstance(actor, HttpResponse):
        return actor
    query = str(request.GET.get("q", "")).strip()
    if not 2 <= len(query) <= 64:
        return JsonResponse({"error": {"code": "invalid_query", "message": "Enter a name or ticker (2–64 characters)."}}, status=400)
    try:
        retry_after = quote_retry_after(actor.pk)
        if retry_after:
            return JsonResponse({"error": {"code": "rate_limited", "message": "Search request limit reached."}},
                                status=429, headers={"Retry-After": str(retry_after)})
        matches = cached_yahoo_search(query)
        return JsonResponse({"matches": matches, "total": len(matches)})
    except YahooQuoteError as exc:
        return JsonResponse({"error": {"code": "yahoo_unavailable", "message": str(exc)}}, status=503)


@never_cache
@require_GET
def yahoo_search(request):
    actor = _access(request)
    if isinstance(actor, HttpResponse):
        return actor
    query = str(request.GET.get("q", "")).strip().upper()
    if not query or len(query) > 15:
        return JsonResponse({"error": {"code": "invalid_query", "message": "Enter a ticker."}}, status=400)
    quote = _yahoo_lookup(actor, query)
    if isinstance(quote, HttpResponse):
        return quote
    return JsonResponse({"matches": [{"symbol": quote.symbol, "price": str(quote.price), "currency": quote.currency, "as_of": quote.as_of.isoformat(), "stale": quote.stale}], "total": 1})


@never_cache
@require_GET
def yahoo_price(request):
    actor = _access(request)
    if isinstance(actor, HttpResponse):
        return actor
    quote = _yahoo_lookup(actor, request.GET.get("symbol", ""))
    if isinstance(quote, HttpResponse):
        return quote
    return JsonResponse({"symbol": quote.symbol, "price": str(quote.price), "currency": quote.currency, "as_of": quote.as_of.isoformat(), "stale": quote.stale, "status": "stale" if quote.stale else "fresh"})


@never_cache
@require_GET
def binance_search(request):
    actor = _access(request)
    if isinstance(actor, HttpResponse):
        return actor
    try:
        from .binance import search, catalog_info
        query = request.GET.get("q", "")
        if not isinstance(query, str) or len(query) > 32:
            raise DomainError("invalid_query", "Search query is too long.")
        pairs = search(query)
        return JsonResponse({"pairs": pairs, "total_pairs": len(pairs), "total_assets": len({row["base_asset"] for row in pairs}), **catalog_info()})
    except (DomainError, ValueError) as exc:
        return _error(exc if isinstance(exc, DomainError) else DomainError("binance_unavailable", "Binance market data is unavailable."))


@never_cache
@require_GET
def binance_price(request):
    actor = _access(request)
    if isinstance(actor, HttpResponse):
        return actor
    try:
        from .binance import ticker
        return JsonResponse(ticker(request.GET.get("symbol", "")))
    except ValueError:
        return _error(DomainError("binance_unavailable", "Binance market data is unavailable."))


@never_cache
@require_GET
@gzip_page
def state(request):
    actor = _access(request)
    if isinstance(actor, HttpResponse):
        return actor
    try:
        family_id = _family_scope(actor)
        from .state_cache import warm_state
        result = warm_state(request, actor, family_id, state_service=_services())
        # A cold producer can wait on providers/the process cache lock. Recheck
        # the session identity and selected financial context before disclosing.
        current_actor = _access(request)
        if isinstance(current_actor, HttpResponse):
            return current_actor
        if (current_actor.pk != actor.pk
                or getattr(current_actor, "created_at", None) != getattr(actor, "created_at", None)):
            raise DomainError("identity_changed", "Your account identity changed. Refresh again.")
        if _family_scope(current_actor) != family_id:
            raise DomainError("scope_changed", "Your financial context changed. Refresh again.")
        if "page" in request.GET:
            from .paging import page_state
            result = page_state(result, request.GET, private_dates=capital_selected())
        result["scope"] = {"type": "family" if family_id is not None else "personal", "family_id": family_id}
        return JsonResponse(result)
    except DomainError as exc:
        return _error(exc)


@never_cache
@require_POST
def prepare(request):
    actor = _access(request, write=True)
    if isinstance(actor, HttpResponse):
        return actor
    try:
        command = _body(request)
        if command.get("action") == "import":
            from .exchange import map_package
            data = command.get("data", {})
            if not isinstance(data, dict):
                raise DomainError("invalid_import", "Expected an import package and mappings.")
            command = {**command, "data": {"package": map_package(data.get("package"), data.get("account_map"), data.get("instrument_map"))}}
        family_id = _family_scope(actor)
        created_at = getattr(actor, "created_at", None)
        if not isinstance(created_at, datetime):
            raise DomainError("identity_unavailable", "Identity metadata is unavailable. No operation was confirmed.")
        draft = wire(_services().prepare(actor.pk, command, family_id=family_id, compact=True))
        authority = {**draft, "_scope_family_id": family_id, "_actor_created_at": created_at.isoformat()}
        if real_selected():
            authority["_portfolio_stamp"] = selected_portfolio().stamp
        token = seal_draft(authority, actor_id=actor.pk, key=settings.SECRET_KEY)
        return JsonResponse({"draft": draft, "draft_token": token, "expires_in": 900})
    except DomainError as exc:
        return _error(exc)


@never_cache
@require_POST
def commit(request):
    actor = _access(request, write=True)
    if isinstance(actor, HttpResponse):
        return actor
    try:
        capability = open_draft(_body(request).get("draft_token"), actor_id=actor.pk, key=settings.SECRET_KEY)
        draft = dict(capability["draft"])
        current_stamp = selected_portfolio().stamp if real_selected() else None
        if draft.pop("_portfolio_stamp", None) != current_stamp:
            raise DomainError("scope_changed", "Create a new preview in your current session.")
        if not isinstance(draft.get("scope_id"), str) or not draft["scope_id"]:
            raise DomainError("scope_changed", "Create a new preview for this financial space.")
        actor_created_at = draft.pop("_actor_created_at", None)
        if not isinstance(actor_created_at, str) or not actor_created_at:
            raise DomainError("identity_changed", "Create a new preview for this account identity.")
        family_id = _family_scope(actor)
        if "_scope_family_id" not in draft or draft.pop("_scope_family_id") != family_id:
            raise DomainError("scope_changed", "Your financial context changed. Create a new preview.")
        result = _services().commit(actor.pk, draft, idempotency_key=capability["idempotency_key"], family_id=family_id, expected_actor_created_at=actor_created_at, compact=True)
        command = draft.get("command") or {}
        if (current_stamp and result.get("confirmed") and command.get("action") == "event"
                and not command.get("delete") and (command.get("data") or {}).get("kind") in ("buy", "sell")):
            from miniapp.funnel import record_request_server_event
            from django.db import transaction
            # Optional measurement must never change a successful trade response.
            transaction.on_commit(lambda: record_request_server_event(
                request, user=actor, event_name="first_investment_confirmed",
                idempotency_key="first-investment-confirmed",
            ), robust=True)
        return JsonResponse(wire(result))
    except DomainError as exc:
        return _error(exc)


@never_cache
@require_GET
def historical_rate(request):
    actor = _access(request)
    if isinstance(actor, HttpResponse):
        return actor
    from .rates import PendingRate, fetch_rate
    try:
        return JsonResponse(fetch_rate(request.GET.get("currency", ""), request.GET.get("date", "")))
    except PendingRate as exc:
        return JsonResponse({"pending_rate": True, "reason": exc.reason, "message": str(exc)}, status=202)


@never_cache
@require_GET
def trade_close(request):
    actor = _access(request)
    if isinstance(actor, HttpResponse):
        return actor
    if not capital_selected():
        return JsonResponse({'error': {'code': 'canary_only'}}, status=404)
    from .trade_close import historical_close, TradeCloseRateLimited
    from .models import Instrument
    from .services import _scope, _assert_access
    try:
        family_id = _family_scope(actor)
        scope = _scope(actor.pk, family_id)
        _assert_access(scope, actor.pk, family_id)
        provider, symbol, currency, day = (request.GET.get(k, '') for k in ('provider', 'symbol', 'currency', 'date'))
        iid = request.GET.get('instrument_id')
        if iid:
            from uuid import UUID
            try:
                identifier = UUID(iid)
            except (ValueError, TypeError, AttributeError) as exc:
                raise DomainError('invalid_instrument', 'Оберіть інструмент.') from exc
            instrument = Instrument.objects.filter(scope=scope, pk=identifier, voided_at__isnull=True).first()
            listings = instrument.listings if instrument and isinstance(instrument.listings, list) else []
            if not any(isinstance(row, dict) and row.get('ticker') == symbol and row.get('currency') == currency
                       and str(row.get('exchange', '')).lower() == provider for row in listings):
                raise DomainError('forbidden', 'Лістинг недоступний у цьому портфелі.')
        retry = quote_retry_after(actor.pk)
        if retry:
            return JsonResponse(dict(status='retry', date=day, price='', currency=currency, source=provider, symbol=symbol),
                                status=429, headers={'Retry-After': str(retry)})
        if request.GET.get('interval') == '5m' and iid:
            from .trade_close import intraday_prices
            return JsonResponse(intraday_prices(provider, symbol, currency))
        return JsonResponse(historical_close(provider, symbol, currency, day))
    except TradeCloseRateLimited as exc:
        return JsonResponse(dict(status='retry', date=day, price='', currency=currency, source=provider, symbol=symbol),
                            status=429, headers={'Retry-After': exc.retry_after})
    except (DomainError, YahooQuoteError) as exc:
        return _error(exc if isinstance(exc, DomainError) else DomainError('invalid_quote', 'Перевірте лістинг і валюту.'))


@never_cache
@require_POST
def tax_preview(request):
    actor = _access(request)
    if isinstance(actor, HttpResponse):
        return actor
    if getattr(settings, "INVESTMENTS_TAX_INTERNAL_ENABLED", False) is not True:
        return _tax_unavailable()
    from .tax import annual_tax
    from django.utils import timezone
    try:
        payload = _body(request)
        year = payload.get("year")
        policy = _policy_for_request(year)
        data = _services().tax_state(actor.pk, family_id=_family_scope(actor))
        from .declaration_inputs import declaration_inputs
        profile, evidence = declaration_inputs(payload)
        from .test_export_inputs import synthetic_report_inputs
        data = synthetic_report_inputs(data, payload, enabled=settings.DEBUG)
        result = annual_tax(data["replay"], year, policy,
                            history_confirmed=evidence.get("all_accounts_confirmed") is True,
                            today=timezone.localdate().isoformat(),
                            carry_loss=evidence.get("prior_loss"),
                            carry_loss_confirmed=evidence.get("prior_loss_confirmed") is True,
                            instruments=data.get("instruments", []))
        if profile.get("residency") != "UA":
            result["complete"] = False
            result["status"] = "preliminary"
            result["warnings"].append({"code": "residency_not_confirmed", "message": "Підтвердьте податкове резидентство України за цей рік.", "blocking": True})
        from .declaration_validation import declaration_fields, validate_declaration
        validation = validate_declaration(result, profile, evidence, today=timezone.localdate().isoformat())
        return JsonResponse(wire({"calculation": result, "declaration_fields": declaration_fields(result, evidence), "declaration_validation": validation, "revision": data["revision"], "source_revisions": data.get("source_revisions", [])}))
    except (TypeError, ValueError) as exc:
        if isinstance(exc, DomainError):
            return _error(exc)
        return _error(DomainError("invalid_year", "Choose a supported tax year."))


def _download(content, filename, content_type):
    response = HttpResponse(content, content_type=content_type)
    response["Content-Disposition"] = f'attachment; filename="{filename}"'
    response["X-Content-Type-Options"] = "nosniff"
    return response


def _export_events(data, filters, *, journal=None):
    from .filters import event_matches_accounts
    if not isinstance(filters, dict):
        raise DomainError("invalid_filter", "Expected export filters.")
    selected = {}
    for name, section in (("account_ids", "accounts"), ("instrument_ids", "instruments")):
        values = filters.get(name, [])
        allowed = {row["id"] for row in data.get(section, [])}
        if not isinstance(values, list) or any(not isinstance(value, str) or value not in allowed for value in values):
            raise DomainError("invalid_filter", "Choose references from your own investment scope.")
        selected[name] = set(values)
    year = filters.get("year")
    if year is not None and (type(year) is not int or not 1900 <= year <= 9999):
        raise DomainError("invalid_filter", "Choose a valid export year.")
    rows = data.get("events", [])
    if journal is not None:
        from .paging import journal_predicates
        _, matches = journal_predicates(data, journal, private_dates=True)
        rows = [row for row in rows if matches(row)]
    return [row for row in rows
            if event_matches_accounts(row, selected["account_ids"])
            and (not selected["instrument_ids"] or row.get("instrument_id") in selected["instrument_ids"])
            and (year is None or str(row.get("trade_date", "")).startswith(str(year) + "-"))]


@never_cache
@require_http_methods(["GET", "POST"])
def export_data(request):
    actor = _access(request, write=request.method == "POST")
    if isinstance(actor, HttpResponse):
        return actor
    from .exchange import csv_template, export_package, export_xlsx
    from .exporting import build_export_package, journal_package
    from .models import InvestmentArtifact
    from datetime import timedelta
    from django.urls import reverse
    from django.utils import timezone
    try:
        payload = _body(request) if request.method == "POST" else request.GET
        format_name = payload.get("format", "csv")
        if format_name == "template" and request.method == "GET":
            return _download(csv_template(), "vydno-investments-template.csv", "text/csv; charset=utf-8")
        if format_name not in {"csv", "xlsx"}:
            raise DomainError("invalid_format", "Choose CSV package, XLSX or CSV template.")
        delivery = payload.get("delivery", "download")
        if delivery not in {"download", "telegram"}:
            raise DomainError("invalid_delivery", "Choose download or your own Telegram.")
        data = wire(_services().state(actor.pk, family_id=_family_scope(actor)))
        filters = payload.get("filters", {}) if request.method == "POST" else {}
        if request.method == "GET" and capital_selected():
            filters = {name: payload.getlist(name) for name in ("account_ids", "instrument_ids")}
            if "year" in payload:
                year = payload["year"]
                if len(year) != 4 or not year.isascii() or not year.isdecimal():
                    raise DomainError("invalid_filter", "Choose a valid export year.")
                filters["year"] = int(year)
        journal = None
        if request.method == "GET" and capital_selected():
            journal = {key: payload.get(key, "") for key in ("from", "to", "kind", "search")}
        events = _export_events(data, filters, journal=journal)
        if real_selected() and (any(filters.values()) or any((journal or {}).values())):
            package = journal_package(data, events)
        else:
            family_id = _family_scope(actor)
            scope = {"type": "family" if family_id is not None else "personal",
                     "family_id": family_id, "partial": family_id is not None}
            package = build_export_package({**data, "events": events}, scope=scope,
                                           include_annual=not real_selected())
        content = export_xlsx(package) if format_name == "xlsx" else export_package(package)
        filename = "vydno-investments.xlsx" if format_name == "xlsx" else "vydno-investments-csv.zip"
        content_type = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet" if format_name == "xlsx" else "application/zip"
        if request.method == "GET":
            return _download(content, filename, content_type)
        artifact = InvestmentArtifact.objects.create(owner_tg_user_id=actor.tg_user_id, filename=filename,
            content_type=content_type, content=content, private=True,
            snapshot={"kind": "export", "revision": data.get("revision", 0), "filters": filters},
            expires_at=timezone.now() + timedelta(days=7))
        result = {"artifact_id": str(artifact.pk), "url": reverse("miniapp:investment-artifact", args=[artifact.pk]),
                  "filename": filename, "telegram_sent": False}
        if delivery == "telegram":
            from common.telegram import TelegramSendError
            from common.telegram_upload import send_telegram_document
            try:
                send_telegram_document(bot_token=getattr(settings, "TELEGRAM_BOT_TOKEN", ""), chat_id=actor.tg_user_id,
                    filename=filename, content=content, mime_type=content_type, caption="Ваш експорт інвестицій")
                result["telegram_sent"] = True
            except TelegramSendError:
                result["telegram_error"] = "Надсилання не підтверджено. Автоматично не повторюємо; файл можна завантажити тут."
        return JsonResponse(result)
    except DomainError as exc:
        return _error(exc)


@never_cache
@require_POST
def import_parse(request):
    """Read-only first step: never create identities/accounts from file metadata."""
    actor = _access(request, write=True)
    if isinstance(actor, HttpResponse):
        return actor
    import base64
    import binascii
    from .exchange import read_flat_csv, read_package, read_xlsx, package_references
    try:
        payload = _body(request)
        try:
            content = base64.b64decode(payload.get("content", ""), validate=True)
        except (TypeError, ValueError, binascii.Error) as exc:
            raise DomainError("invalid_upload", "Choose a valid bounded CSV or ZIP file.") from exc
        name = payload.get("filename", "")
        if not isinstance(name, str):
            raise DomainError("invalid_upload", "Choose a CSV or ZIP file.")
        if name.lower().endswith(".zip"):
            package = read_package(content)
        elif name.lower().endswith(".xlsx"):
            package = read_xlsx(content)
        elif name.lower().endswith(".csv"):
            package = read_flat_csv(content, delimiter=payload.get("delimiter", ","), decimal_separator=payload.get("decimal_separator", "."))
        else:
            raise DomainError("invalid_upload", "Only canonical ZIP, XLSX and UTF-8 CSV files are supported.")
        return JsonResponse({"package": package, "references": package_references(package),
                             "row_count": len(package.get("events", [])), "requires_confirmation": True})
    except DomainError as exc:
        return _error(exc)


@never_cache
@require_POST
def report_create(request):
    actor = _access(request, write=True)
    if isinstance(actor, HttpResponse):
        return actor
    if getattr(settings, "INVESTMENTS_TAX_INTERNAL_ENABLED", False) is not True:
        return _tax_unavailable()
    from datetime import timedelta
    from django.urls import reverse
    from django.utils import timezone
    from .models import InvestmentArtifact
    from .reports import generate_package
    from .tax import annual_tax
    try:
        payload = _body(request)
        year = payload.get("year")
        policy = _policy_for_request(year)
        from .declaration_inputs import declaration_inputs
        profile, evidence = declaration_inputs(payload)
        if not isinstance(profile, dict) or not isinstance(profile.get("name"), str) or not profile["name"].strip():
            raise DomainError("missing_profile", "Enter the taxpayer's own name.")
        if not isinstance(profile.get("tax_id"), str) or not profile["tax_id"].isascii() or not profile["tax_id"].isdigit() or len(profile["tax_id"]) != 10:
            raise DomainError("missing_profile", "Enter a 10-digit taxpayer identification number.")
        if payload.get("confirmed") is not True:
            raise DomainError("confirmation_required", "Confirm the taxpayer, tax residency and report inputs.")
        if payload.get("mode", "investment_data") not in {"investment_data", "full_declaration", "preview", "for_filing"}:
            raise DomainError("invalid_report_mode", "Choose a supported declaration mode.")
        if payload.get("background") is True:
            from . import report_jobs
            job = report_jobs.queue(actor, payload, family_id=_family_scope(actor))
            return JsonResponse({**report_jobs.public(job), "status_url": reverse("miniapp:investment-report-job", args=[job.pk])}, status=202)
        data = wire(_services().tax_state(actor.pk, family_id=_family_scope(actor)))
        if payload.get("revision") != data["revision"] or payload.get("source_revisions") != data.get("source_revisions"):
            raise DomainError("revision_conflict", "The history changed. Refresh and review the report again.")
        if len(data.get("replay", {}).get("events", {})) >= 500:
            from . import report_jobs
            job = report_jobs.queue(actor, payload, family_id=_family_scope(actor))
            return JsonResponse({**report_jobs.public(job), "status_url": reverse("miniapp:investment-report-job", args=[job.pk])}, status=202)
        from .test_export_inputs import synthetic_report_inputs
        data = synthetic_report_inputs(data, payload, enabled=settings.DEBUG)
        calculation = wire(annual_tax(data["replay"], year, policy,
                    history_confirmed=evidence.get("all_accounts_confirmed") is True,
                    today=timezone.localdate().isoformat(), carry_loss=evidence.get("prior_loss"),
                    carry_loss_confirmed=evidence.get("prior_loss_confirmed") is True,
                    instruments=data.get("instruments", [])))
        from .test_export_inputs import supported_stock_calculation
        stock_calculation = supported_stock_calculation(data, year, policy, today=timezone.localdate().isoformat())
        if stock_calculation is not None:
            calculation['supported_stock_calculation'] = stock_calculation
        from .declaration_validation import validate_declaration
        validation = validate_declaration(calculation, profile, evidence, today=timezone.localdate().isoformat())
        if payload.get("mode") in {"for_filing", "full_declaration"} and not validation["filing_ready"]:
            return JsonResponse({"error": {"code": "filing_not_ready", "message": "Для подання бракує перевірок.", "blockers": validation["blockers"]}, "declaration_validation": validation}, status=400)
        now = timezone.now()
        profile = {**profile, "synthetic_no_other_income_deductions_credits":
                   data.get("synthetic_test_assumptions", {}).get("no_other_income_deductions_credits") is True}
        snapshot = {"inputs": data, "calculation": calculation, "profile": profile,
                    "mode": payload.get("mode", "investment_data"), "year": year, "generated_at": now.isoformat(),
                    "policy": policy, "revision": data["revision"],
                    "source_revisions": data.get("source_revisions", []),
                    "declaration_evidence": evidence, "declaration_validation": validation,
                    "evaluation_date": timezone.localdate().isoformat()}
        content = generate_package({**data["replay"], **calculation}, year=year, profile=profile,
                                   instruments=data["instruments"], metadata=snapshot)
        artifact = InvestmentArtifact.objects.create(owner_tg_user_id=actor.tg_user_id,
                    filename=f"vydno-declaration-project-{year}.zip", content_type="application/zip",
                    content=content, expires_at=now + timedelta(days=7), snapshot=snapshot,
                    policy_version=policy["id"], private=True)
        return JsonResponse({"download_url": reverse("miniapp:investment-artifact", args=[artifact.pk]),
                             "expires_at": artifact.expires_at.isoformat(), "status": calculation["status"], "project_only": True})
    except DomainError as exc:
        return _error(exc)


@never_cache
@require_GET
def report_job_list(request):
    actor = _access(request)
    if isinstance(actor, HttpResponse):
        return actor
    if getattr(settings, "INVESTMENTS_TAX_INTERNAL_ENABLED", False) is not True:
        return _tax_unavailable()
    from django.urls import reverse
    from django.utils import timezone
    from . import report_jobs
    from .models import InvestmentReportJob
    rows = InvestmentReportJob.objects.filter(owner_tg_user_id=actor.pk,
            actor_created_at=actor.created_at, expires_at__gt=timezone.now()).order_by("-created_at")[:20]
    jobs = []
    for job in rows:
        try:
            report_jobs._identity(job)
        except DomainError:
            continue
        result = report_jobs.public(job)
        result["status_url"] = reverse("miniapp:investment-report-job", args=[job.pk])
        if job.status == "ready" and job.artifact_id:
            result["download_url"] = reverse("miniapp:investment-artifact", args=[job.artifact_id])
        jobs.append(result)
    return JsonResponse({"jobs": jobs})


@never_cache
@require_GET
def report_job_status(request, job_id):
    actor = _access(request)
    if isinstance(actor, HttpResponse):
        return actor
    if getattr(settings, "INVESTMENTS_TAX_INTERNAL_ENABLED", False) is not True:
        return _tax_unavailable()
    from django.urls import reverse
    from django.utils import timezone
    from . import report_jobs
    from .models import InvestmentReportJob
    job = InvestmentReportJob.objects.filter(pk=job_id, owner_tg_user_id=actor.pk,
                                            actor_created_at=actor.created_at, expires_at__gt=timezone.now()).first()
    if job is None:
        return JsonResponse({"error": "not_found"}, status=404)
    try:
        report_jobs._identity(job)
        result = report_jobs.public(job)
        if job.status == "ready" and job.artifact_id:
            result["download_url"] = reverse("miniapp:investment-artifact", args=[job.artifact_id])
        return JsonResponse(result)
    except DomainError:
        return JsonResponse({"error": "not_found"}, status=404)


@never_cache
@require_GET
def artifact_download(request, artifact_id):
    actor = _access(request)
    if isinstance(actor, HttpResponse):
        return actor
    from django.utils import timezone
    from .models import InvestmentArtifact
    artifact = InvestmentArtifact.objects.filter(pk=artifact_id, owner_tg_user_id=actor.tg_user_id,
                    private=True, deleted_at__isnull=True, expires_at__gt=timezone.now()).first()
    if artifact is None:
        return JsonResponse({"error": {"code": "not_found", "message": "File is unavailable or expired."}}, status=404)
    tax_artifact = (artifact.snapshot.get("kind") in {"tax", "declaration"}
                    or "calculation" in artifact.snapshot
                    or artifact.filename.startswith("vydno-declaration-"))
    if getattr(settings, "INVESTMENTS_TAX_INTERNAL_ENABLED", False) is not True and tax_artifact:
        return _tax_unavailable()
    return _download(bytes(artifact.content), artifact.filename, artifact.content_type)
