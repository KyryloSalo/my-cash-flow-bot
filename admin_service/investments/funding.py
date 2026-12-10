"""Explicit native-currency funding legs; the actual FX is never an NBU quote."""
from decimal import localcontext
import re

from .money import DomainError, PRECISION, ZERO, decimal_value, money_round


def funding_source_id(row, default=None):
    """Absent means broker default; explicit null means an external source."""
    value = row.get("source_account_id", default)
    if value is None:
        return None
    integer = type(value) is int and value > 0
    string = (isinstance(value, str) and value.isascii() and value.isdigit()
              and not value.startswith("0") and len(value) <= 19)
    if not (integer or string):
        raise DomainError("invalid_funding_source", "Select a valid funding source.", field="source_account_id")
    result = int(value)
    if not 0 < result < (1 << 63):
        raise DomainError("invalid_funding_source", "Funding source identifier is out of range.", field="source_account_id")
    return result


def fee_payer(row, fee):
    payer = fee.get("payer", "broker")
    if payer not in {"broker", "source"}:
        raise DomainError("invalid_fee_payer", "Choose broker or source for each fee.")
    if payer == "source" and row["kind"] not in {"deposit", "withdrawal"}:
        raise DomainError("unsupported_fee_payer", "Source-paid fees require an explicit funding event.")
    return payer


def funding_terms(row, *, source_currency=None):
    """Validate the two actual legs and identify the primary transfer principal.

    source_amount includes source-paid fees on deposits, and is net received on
    withdrawals. Broker fees are debited only by broker replay. A manual FX rate
    is source-currency units per one broker-currency unit, separate from NBU.
    """
    with localcontext() as context:
        context.prec = PRECISION
        if row["kind"] not in {"deposit", "withdrawal"}:
            raise DomainError("invalid_funding", "A deposit or withdrawal is required.")
        currency = row["currency"]
        declared = row.get("source_currency", source_currency or currency)
        if not isinstance(declared, str) or not re.fullmatch(r"[A-Z][A-Z0-9]{2,11}", declared):
            raise DomainError("invalid_currency", "source_currency must be a valid currency or asset unit.")
        if source_currency is not None and declared != source_currency:
            raise DomainError("source_currency_mismatch", "The source leg must match the primary account currency.")
        amount = decimal_value(row["amount"], "amount", positive=True)
        source_fees = ZERO
        for fee in row.get("fees", []):
            if fee_payer(row, fee) == "source":
                if fee["currency"] != declared:
                    raise DomainError("unsupported_source_fee_currency", "A source fee must use its primary account currency.")
                source_fees += decimal_value(fee["amount"], "fee.amount")
        is_deposit = row["kind"] == "deposit"
        rate = None
        if declared != currency:
            if row.get("source_amount") is None or row.get("fx_rate") is None:
                raise DomainError("missing_funding_fx", "Enter both actual amounts and the source-per-broker exchange rate.")
            rate = decimal_value(row["fx_rate"], "fx_rate", positive=True)
        expected = amount if rate is None else amount * rate
        expected_source = expected + source_fees if is_deposit else expected - source_fees
        source = decimal_value(row.get("source_amount", expected_source), "source_amount", positive=True)
        principal = source - source_fees if is_deposit else source + source_fees
        if principal <= ZERO or money_round(principal) != money_round(expected):
            raise DomainError("inconsistent_funding", "Actual funding legs, fee payer and exchange rate do not reconcile.")
        return {"source_currency": declared, "source_amount": source,
                "broker_currency": currency, "broker_amount": amount,
                "source_fees": source_fees, "principal": principal, "fx_rate": rate,
                "source_cash_effect": -source if is_deposit else source}
