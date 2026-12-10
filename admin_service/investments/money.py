"""Exact arithmetic shared by investment replay and its tax projection.

Wire amounts are decimal strings. Floats must never be converted to money.
Keep intermediate values unrounded; round aggregate presentation only.
"""
from datetime import date
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP, localcontext
import re


PRECISION = 60
ZERO = Decimal("0")
ONE = Decimal("1")
CENT = Decimal("0.01")
_DECIMAL = re.compile(r"-?[0-9]{1,24}(?:\.[0-9]{1,24})?\Z")
_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}\Z")


class DomainError(ValueError):
    """A rejected input, not an unavailable quotation or historical rate."""

    def __init__(self, code, message, *, event_id=None, field=None):
        super().__init__(message)
        self.code = code
        self.event_id = event_id
        self.field = field


def decimal_value(value, field, *, positive=False, signed=False):
    if not isinstance(value, (str, Decimal)):
        raise DomainError("invalid_decimal", f"{field}: use a decimal string.", field=field)
    text = str(value) if isinstance(value, str) else format(value, "f")
    if len(text) > 50 or not _DECIMAL.fullmatch(text):
        raise DomainError("invalid_decimal", f"{field}: invalid decimal or precision.", field=field)
    try:
        number = Decimal(text)
    except InvalidOperation as exc:
        raise DomainError("invalid_decimal", f"{field}: invalid decimal.", field=field) from exc
    if not number.is_finite() or (positive and number <= ZERO) or (not signed and number < ZERO):
        raise DomainError("invalid_decimal", f"{field}: amount is outside its allowed range.", field=field)
    return number


def iso_date(value, field):
    if not isinstance(value, str) or not _DATE.fullmatch(value):
        raise DomainError("invalid_date", f"{field}: use an ISO calendar date.", field=field)
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise DomainError("invalid_date", f"{field}: invalid calendar date.", field=field) from exc


def money_round(value):
    with localcontext() as context:
        context.prec = PRECISION
        return value.quantize(CENT, rounding=ROUND_HALF_UP)


def wire(value):
    """Serialize exact results without creating binary floats or exponent strings."""
    if isinstance(value, Decimal):
        return format(value if value else ZERO, "f")
    if isinstance(value, dict):
        return {key: wire(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [wire(item) for item in value]
    return value


def optional_sum(values):
    values = list(values)
    return None if any(value is None for value in values) else sum(values, ZERO)
