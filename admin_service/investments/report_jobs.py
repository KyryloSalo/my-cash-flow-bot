"""Durable, owner-bound report jobs with fenced delivery and frozen inputs."""
from datetime import timedelta
import hashlib
import json
import logging
from uuid import uuid4

from django.conf import settings
from django.db import transaction
from django.db.models import Q
from django.utils import timezone

from .tax import annual_tax
from .models import InvestmentArtifact, InvestmentReportJob
from .money import DomainError, wire
from .policies import get_policy

logger = logging.getLogger(__name__)


def source_revisions(user_id, family_id=None):
    from . import services
    scopes = [services._scope(user_id, None)]
    if family_id is not None:
        scopes.append(services._scope(user_id, family_id))
    return [{"scope": "family" if scope.family_id is not None else "personal",
             "family_id": scope.family_id, "revision": scope.revision} for scope in scopes]


def _identity(job, *, lock=False):
    from users.models import TelegramUser
    from . import services
    actors = TelegramUser.objects.select_for_update() if lock else TelegramUser.objects
    actor = actors.filter(tg_user_id=job.owner_tg_user_id).first()
    if actor is None or actor.created_at != job.actor_created_at:
        raise DomainError("actor_deleted", "The report identity is no longer available.")
    services._scope(actor.pk, job.family_id)
    return actor


def dispatch(job_id):
    """The durable DB row survives publish failure; periodic recovery republishes it."""
    if getattr(settings, "INVESTMENTS_TAX_INTERNAL_ENABLED", False) is not True:
        return
    from .tasks import build_report
    try:
        build_report.apply_async(args=[str(job_id)], retry=False)
    except Exception:
        InvestmentReportJob.objects.filter(pk=job_id, status="queued").update(error_code="worker_unavailable")
        logger.warning("Investment report delivery deferred; recovery will retry")


def queue(actor, payload, *, family_id=None):
    if getattr(settings, "INVESTMENTS_TAX_INTERNAL_ENABLED", False) is not True:
        raise DomainError("tax_coming_soon", "Податки — Скоро")
    if payload.get("confirmed") is not True:
        raise DomainError("confirmation_required", "Confirm report generation before creating a job.")
    year = int(payload.get("year", 0))
    policy = get_policy(year)
    from .declaration_inputs import declaration_inputs
    profile, evidence = declaration_inputs(payload)
    if not profile.get("full_name") or not (len(profile.get("tax_id", "")) == 10 and profile["tax_id"].isascii() and profile["tax_id"].isdigit()):
        raise DomainError("missing_profile", "Enter the taxpayer name and 10-digit identification number.")
    mode = payload.get("mode", "investment_data")
    if mode not in {"investment_data", "preview", "for_filing", "full_declaration"}:
        raise DomainError("invalid_report_mode", "Choose a supported declaration mode.")
    evaluation_date = timezone.localdate().isoformat()
    if mode in {"for_filing", "full_declaration"}:
        from . import services
        from .declaration_validation import validate_declaration
        data = services.tax_state(actor.pk, family_id=family_id)
        result = annual_tax(data["replay"], year, policy, today=evaluation_date,
                            carry_loss=evidence.get("prior_loss"), carry_loss_confirmed=evidence.get("prior_loss_confirmed") is True,
                            history_confirmed=evidence.get("all_accounts_confirmed") is True, instruments=data.get("instruments", []))
        if not validate_declaration(result, profile, evidence, today=evaluation_date)["filing_ready"]:
            raise DomainError("filing_not_ready", "Declaration verification is incomplete.")
    revisions = source_revisions(actor.pk, family_id)
    # tax_state exposes the personal revision; every included namespace is
    # independently fenced by source_revisions, including the family scope.
    expected_revision = revisions[0]["revision"]
    supplied_sources = payload.get("source_revisions")
    if (type(payload.get("revision")) is not int or not isinstance(supplied_sources, list)
            or any(not isinstance(row, dict) or type(row.get("revision")) is not int for row in supplied_sources)
            or payload.get("revision") != expected_revision or supplied_sources != revisions):
        raise DomainError("revision_conflict", "History changed; repeat the report preview.")
    allowed = ("year", "revision", "source_revisions", "mode")
    body = wire({key: payload[key] for key in allowed if key in payload})
    body.update(profile=profile, declaration_evidence=evidence, _as_of=evaluation_date)
    body["_policy_snapshot"] = wire(policy)
    canonical = json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    key = payload.get("request_id") or "inputs-" + digest
    if not isinstance(key, str) or not key.strip() or len(key) > 128:
        raise DomainError("invalid_request_id", "Use a valid report request identifier.")
    with transaction.atomic():
        from users.models import TelegramUser
        if not TelegramUser.objects.select_for_update().filter(pk=actor.pk, created_at=actor.created_at).exists():
            raise DomainError("actor_deleted", "The original taxpayer identity no longer exists.")
        job, created = InvestmentReportJob.objects.get_or_create(
            owner_tg_user_id=actor.pk, request_key=key,
            defaults={"actor_created_at": actor.created_at, "family_id": family_id,
                      "digest": digest, "payload": body,
                      "expires_at": timezone.now() + timedelta(days=7)},
        )
        if job.actor_created_at != actor.created_at or job.digest != digest or job.family_id != family_id:
            raise DomainError("idempotency_conflict", "This report request already names different inputs.")
        if job.expires_at <= timezone.now():
            raise DomainError("job_expired", "Confirm a new report request.")
        if created:
            transaction.on_commit(lambda: dispatch(str(job.pk)))
        elif job.status == "failed" and payload.get("retry") is True and job.error_code == "internal_error":
            job.status, job.error_code, job.progress = "queued", "", 0
            job.save(update_fields=["status", "error_code", "progress", "updated_at"])
            transaction.on_commit(lambda: dispatch(str(job.pk)))
        return job


def public(job):
    value = {"job_id": str(job.pk), "status": job.status, "progress": job.progress,
             "error_code": job.error_code, "year": job.payload.get("year"),
             "created_at": job.created_at.isoformat(), "expires_at": job.expires_at.isoformat()}
    if job.status == "ready" and job.artifact_id:
        value["artifact_id"] = str(job.artifact_id)
    return value


def _progress(job_id, token, value):
    updated = InvestmentReportJob.objects.filter(pk=job_id, status="running", lease_token=token).update(
        progress=value, updated_at=timezone.now(), lease_expires_at=timezone.now() + timedelta(minutes=12))
    if updated != 1:
        raise DomainError("job_lease_lost", "Another worker now owns this report.")


def execute(job_id):
    """Freeze a consistent source revision before CPU work; never hold financial locks during PDF rendering."""
    if getattr(settings, "INVESTMENTS_TAX_INTERNAL_ENABLED", False) is not True:
        return
    now, token = timezone.now(), uuid4()
    with transaction.atomic():
        job = InvestmentReportJob.objects.select_for_update().filter(pk=job_id).first()
        if job is None or job.status in {"ready", "cancelled"} or job.expires_at <= now:
            return
        if job.status == "running" and job.lease_expires_at and job.lease_expires_at > now:
            return
        if job.status == "failed":
            return
        job.status, job.progress, job.error_code = "running", 5, ""
        job.lease_token, job.lease_expires_at = token, now + timedelta(minutes=12)
        job.attempts += 1
        job.save(update_fields=["status", "progress", "error_code", "lease_token", "lease_expires_at", "attempts", "updated_at"])
    try:
        _identity(job)
        from . import reports, services
        body = job.payload
        expected = body["source_revisions"]
        if source_revisions(job.owner_tg_user_id, job.family_id) != expected:
            raise DomainError("revision_conflict", "History changed before the report input snapshot.")
        data = services.tax_state(job.owner_tg_user_id, family_id=job.family_id)
        if data["source_revisions"] != expected or source_revisions(job.owner_tg_user_id, job.family_id) != expected:
            raise DomainError("revision_conflict", "History changed while freezing the report input snapshot.")
        _progress(job.pk, token, 25)
        year, policy = int(body["year"]), body["_policy_snapshot"]
        from .declaration_inputs import declaration_inputs
        from .declaration_validation import validate_declaration
        profile, evidence = declaration_inputs(body)
        result = annual_tax(data["replay"], year, policy,
                            carry_loss=evidence.get("prior_loss"),
                            carry_loss_confirmed=evidence.get("prior_loss_confirmed") is True,
                            history_confirmed=evidence.get("all_accounts_confirmed") is True,
                            today=body["_as_of"], instruments=data.get("instruments", []))
        profile = {**profile, "year": year}
        validation = validate_declaration(wire(result), profile, evidence, today=body["_as_of"])
        if body.get("mode") in {"for_filing", "full_declaration"} and not validation["filing_ready"]:
            raise DomainError("filing_not_ready", "Declaration verification is incomplete.")
        # Store primary input authority once in the immutable ZIP. The complete
        # derived replay is already retained in snapshot.json in that same ZIP.
        primary = {key: value for key, value in data.items() if key not in {"replay", "positions", "cash", "warnings"}}
        inputs_bytes = json.dumps(primary, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
        input_ref = {"revision": data["revision"], "source_revisions": expected,
                     "archive_member": "inputs.json", "sha256": hashlib.sha256(inputs_bytes).hexdigest()}
        snapshot = wire({"inputs": input_ref, "calculation": result, "profile": profile, "year": year,
                         "mode": body.get("mode", "investment_data"), "policy": policy,
                         "revision": body["revision"], "generated_at": job.created_at.isoformat(),
                         "source_revisions": expected, "declaration_evidence": evidence,
                         "evaluation_date": body["_as_of"], "declaration_validation": validation})
        _progress(job.pk, token, 60)
        blob = reports.generate_package({**data["replay"], **wire(result)}, year=year, profile=profile,
                                        instruments=data["instruments"], policy_snapshot=policy, inputs_snapshot_bytes=inputs_bytes,
                                        metadata={**snapshot, "job_id": str(job.pk)})
        _progress(job.pk, token, 95)
        _identity(job)
        with transaction.atomic():
            _identity(job, lock=True)
            current = InvestmentReportJob.objects.select_for_update().get(pk=job.pk)
            if current.status != "running" or current.lease_token != token or current.expires_at <= timezone.now():
                return
            artifact = InvestmentArtifact.objects.create(
                owner_tg_user_id=job.owner_tg_user_id, family_id=None, portfolio=None,
                filename=f"vydno-investments-{year}.zip", content_type="application/zip", content=blob,
                expires_at=job.expires_at, snapshot=snapshot, policy_version=policy["id"], private=True)
            current.status, current.progress, current.error_code = "ready", 100, ""
            current.artifact = artifact
            current.lease_token, current.lease_expires_at = None, None
            current.save(update_fields=["status", "progress", "error_code", "artifact", "lease_token", "lease_expires_at", "updated_at"])
    except Exception as exc:
        if isinstance(exc, DomainError):
            code = exc.code
        else:
            code = "internal_error"
            logger.error("Investment report worker failed (%s)", type(exc).__name__)
        cancelled = code in {"actor_deleted", "forbidden", "membership_required", "source_access_incomplete"}
        InvestmentReportJob.objects.filter(pk=job.pk, status="running", lease_token=token).update(
            status="cancelled" if cancelled else "failed", error_code=code,
            lease_token=None, lease_expires_at=None, updated_at=timezone.now())


def recover(limit=20):
    if getattr(settings, "INVESTMENTS_TAX_INTERNAL_ENABLED", False) is not True:
        return 0
    now = timezone.now()
    eligible = InvestmentReportJob.objects.filter(expires_at__gt=now).filter(
        Q(status="queued") | Q(status="running", lease_expires_at__lte=now))
    ids = list(eligible.order_by("created_at").values_list("pk", flat=True)[:limit])
    for job_id in ids:
        dispatch(job_id)
    return len(ids)
