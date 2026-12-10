"""Canonical account endpoints shared by journal and export projections."""

INTER_ACCOUNT_TRANSFERS = frozenset({"cash_transfer", "position_transfer"})


def event_matches_accounts(row, account_ids):
    """FX is local to account_id; unrelated payload keys are not endpoints."""
    return (not account_ids or row.get("account_id") in account_ids
            or (row.get("kind") in INTER_ACCOUNT_TRANSFERS
                and row.get("destination_account_id") in account_ids))
