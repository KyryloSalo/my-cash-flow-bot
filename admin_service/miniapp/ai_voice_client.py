from __future__ import annotations

import base64
import json
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from django.conf import settings


class MiniAppAiVoiceError(Exception):
    def __init__(self, message: str, *, status: int = 503) -> None:
        super().__init__(message)
        self.status = status
        self.ai_usage = {}


def _http_error_detail(exc: HTTPError) -> str | None:
    try:
        payload = json.loads(exc.read().decode("utf-8"))
    except (AttributeError, UnicodeDecodeError, json.JSONDecodeError, OSError):
        return None
    if not isinstance(payload, dict):
        return None
    detail = payload.get("detail")
    if not isinstance(detail, str):
        return None
    detail = detail.strip()
    return detail[:500] or None


def request_ai_voice_parse(*, audio_bytes: bytes, mime_type: str, default_currency: str) -> dict[str, object]:
    token = str(settings.BILLING_INTERNAL_TOKEN or "").strip()
    if not token:
        raise MiniAppAiVoiceError("Voice recognition is temporarily unavailable.")

    payload = json.dumps(
        {
            "audio_base64": base64.b64encode(audio_bytes).decode("ascii"),
            "mime_type": mime_type,
            "default_currency": default_currency,
        }
    ).encode("utf-8")
    request = Request(
        f"{str(settings.MINIAPP_BOT_INTERNAL_BASE_URL).rstrip('/')}/internal/miniapp/parse-audio",
        data=payload,
        headers={
            "Content-Type": "application/json",
            "Accept": "application/json",
            "X-Internal-Token": token,
        },
        method="POST",
    )
    try:
        with urlopen(request, timeout=int(settings.MINIAPP_BOT_INTERNAL_AI_TIMEOUT_SECONDS)) as response:
            body = response.read()
    except HTTPError as exc:
        from .ai_usage_client import error_usage
        def failure(message, *, status=503):
            error = MiniAppAiVoiceError(message, status=status)
            error.ai_usage = error_usage(exc)
            return error
        if exc.code in {400, 413}:
            message = _http_error_detail(exc) or "Voice message could not be processed."
            raise failure(message, status=400) from exc
        raise failure("Voice recognition is temporarily unavailable.") from exc
    except (URLError, TimeoutError, OSError) as exc:
        raise MiniAppAiVoiceError("Voice recognition is temporarily unavailable.") from exc

    try:
        parsed = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise MiniAppAiVoiceError("Voice recognition returned an invalid response.") from exc
    if not isinstance(parsed, dict):
        raise MiniAppAiVoiceError("Voice recognition returned an invalid response.")
    return parsed
