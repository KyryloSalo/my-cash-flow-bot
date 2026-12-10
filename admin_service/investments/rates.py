"""Historical exchange-rate adapter for the National Bank of Ukraine."""
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, localcontext
from hashlib import sha256
import json
import re
from time import sleep
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from .money import iso_date


_BASE_URL = "https://bank.gov.ua/NBU_Exchange/exchange_site"
_CODE = re.compile(r"[A-Z][A-Z0-9]{2,11}\Z")
_MAX_ATTEMPTS = 3
_TIMEOUT = 10


class PendingRate(RuntimeError):
    """A historical quotation could not be safely obtained or validated."""

    def __init__(self, reason, message):
        super().__init__(message)
        self.reason = reason


def _pending(reason, message, exc=None):
    error = PendingRate(reason, message)
    if exc is not None:
        error.__cause__ = exc
    return error


def _date_text(value):
    if not isinstance(value, str):
        raise ValueError("missing date")
    for fmt in ("%d.%m.%Y", "%Y-%m-%d"):
        try:
            return datetime.strptime(value, fmt).date().isoformat()
        except ValueError:
            pass
    raise ValueError("invalid date")


def _request(currency, requested_date):
    compact = requested_date.replace("-", "")
    query = urlencode({"start": compact, "end": compact, "valcode": currency, "json": ""})
    return Request(f"{_BASE_URL}?{query}", headers={"Accept": "application/json"})


def _read(opener, request):
    for attempt in range(_MAX_ATTEMPTS):
        try:
            with opener(request, timeout=_TIMEOUT) as response:
                body = response.read()
            if not body:
                raise _pending("malformed", "NBU returned an empty historical response.")
            return body
        except PendingRate:
            raise
        except (HTTPError, URLError, TimeoutError, OSError) as exc:
            if attempt + 1 == _MAX_ATTEMPTS:
                raise _pending("http", "NBU historical rate is pending after bounded retries.", exc)
            sleep(0.05 * (2 ** attempt))
    raise AssertionError("unreachable")


def fetch_rate(currency: str, requested_date: str, *, opener=urlopen) -> dict:
    """Fetch one NBU historical rate, preserving pending instead of using today."""
    if not isinstance(currency, str) or not _CODE.fullmatch(currency):
        raise _pending("invalid", "Currency must be an uppercase ISO-like code.")
    try:
        iso_date(requested_date, "requested_date")
    except Exception as exc:
        raise _pending("invalid", "Requested date must be an ISO calendar date.", exc)
    if currency == "UAH":
        return {"value": "1", "requested_date": requested_date, "effective_date": requested_date,
                "currency": "UAH", "source": "NBU", "fetched_at": datetime.now(timezone.utc).isoformat(),
                "raw_hash": sha256(b"UAH=1").hexdigest(), "override": False}
    if currency == "USDT":
        raise _pending("unsupported", "USDT is not USD and has no NBU fiat quotation.")

    request = _request(currency, requested_date)
    body = _read(opener, request)
    try:
        rows = json.loads(body.decode("utf-8"), parse_float=Decimal, parse_int=Decimal)
        if not isinstance(rows, list) or not rows:
            raise ValueError("empty response")
        row = next((item for item in rows if isinstance(item, dict) and item.get("cc") == currency), None)
        if row is None:
            raise ValueError("currency mismatch")
        effective = _date_text(row.get("exchangedate"))
        if effective != requested_date:
            raise ValueError("effective date mismatch")
        rate = row.get("rate_per_unit")
        if rate is None:
            rate = row.get("rate")
            units = row.get("units", 1)
            with localcontext() as ctx:
                ctx.prec = 60
                rate = Decimal(rate) / Decimal(units)
        rate = Decimal(rate)
        if not rate.is_finite() or rate <= 0:
            raise ValueError("invalid rate")
    except (UnicodeDecodeError, json.JSONDecodeError, KeyError, TypeError, ValueError, InvalidOperation, ArithmeticError) as exc:
        raise _pending("malformed", "NBU historical response failed validation.", exc)

    return {"value": format(rate, "f"), "requested_date": requested_date, "effective_date": effective,
            "currency": currency, "source": "NBU", "fetched_at": datetime.now(timezone.utc).isoformat(),
            "raw_hash": sha256(body).hexdigest(), "override": False}
