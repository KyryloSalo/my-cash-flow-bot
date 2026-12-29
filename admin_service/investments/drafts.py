"""Short-lived confirmation capabilities, separate from client preview data."""
from uuid import uuid4

from django.core.signing import BadSignature, SignatureExpired, TimestampSigner

from .money import DomainError

SALT = "vydno.investments.confirmation.v1"
MAX_TOKEN_BYTES = 512 * 1024
AUTHORITY_FIELDS = ("command", "scope_id", "revision", "_scope_family_id", "_actor_created_at", "_portfolio_stamp")


def seal_draft(draft, *, actor_id, key):
    # Presentation data must not become authority when producers add a field.
    # In particular, portfolio history never belongs in a confirmation token.
    capability = {name: draft[name] for name in AUTHORITY_FIELDS if name in draft}
    token = TimestampSigner(key=key, salt=SALT, fallback_keys=[]).sign_object(
        {"actor_id": str(actor_id), "draft": capability, "idempotency_key": str(uuid4())},
        compress=True,
    )
    if len(token) > MAX_TOKEN_BYTES:
        raise DomainError("draft_too_large", "Reduce the number of imported rows in one confirmation.")
    return token


def open_draft(token, *, actor_id, key, max_age=900):
    if not isinstance(token, str) or not token or len(token) > MAX_TOKEN_BYTES:
        raise DomainError("invalid_draft", "Request a new confirmation preview.")
    try:
        value = TimestampSigner(key=key, salt=SALT, fallback_keys=[]).unsign_object(token, max_age=max_age)
    except SignatureExpired as exc:
        raise DomainError("draft_expired", "Confirmation expired. Request a new preview.") from exc
    except BadSignature as exc:
        raise DomainError("invalid_draft", "Confirmation is invalid. Request a new preview.") from exc
    if (not isinstance(value, dict) or value.get("actor_id") != str(actor_id)
            or not isinstance(value.get("draft"), dict) or not value.get("idempotency_key")):
        raise DomainError("invalid_draft", "This confirmation belongs to another identity.")
    return value
