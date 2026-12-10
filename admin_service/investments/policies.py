"""Versioned, supported-scope Ukrainian investment tax policy."""
from .policy_definitions import policy_for_year


def get_policy(year: int) -> dict:
    return policy_for_year(year)
