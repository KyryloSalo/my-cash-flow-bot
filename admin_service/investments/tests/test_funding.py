"""Synthetic native-currency funding invariants, not tax-law fixtures."""
from copy import deepcopy
import unittest

from investments.engine import replay
from investments.money import DomainError


def funding(**changes):
    return {"id": "fund", "kind": "deposit", "account_id": "broker",
            "trade_date": "2025-01-01", "sequence": 0, "amount": "100",
            "currency": "EUR", "source_amount": "105", "source_currency": "EUR",
            "fees": [{"amount": "5", "currency": "EUR", "payer": "source"}], **changes}


class FundingReplayTests(unittest.TestCase):
    def test_source_fee_is_not_deducted_again_from_broker(self):
        result = replay([funding()], {}, cash_mode="complete")
        self.assertEqual(result["cash"]["broker"]["EUR"], "100")

    def test_default_broker_fee_keeps_legacy_cash_semantics(self):
        event = funding(source_amount="100", fees=[{"amount": "5", "currency": "EUR"}])
        self.assertEqual(replay([event], {}, cash_mode="complete")["cash"]["broker"]["EUR"], "95")

    def test_inconsistent_source_leg_is_rejected(self):
        with self.assertRaises(DomainError):
            replay([funding(source_amount="104")], {}, cash_mode="complete")

    def test_source_and_broker_fx_are_separate_from_nbu(self):
        event = funding(source_currency="UAH", source_amount="4205", fx_rate="42",
                        currency="USD", fees=[{"amount": "5", "currency": "UAH", "payer": "source"}])
        self.assertEqual(replay([event], {}, cash_mode="complete")["cash"]["broker"]["USD"], "100")
        event.pop("fx_rate")
        with self.assertRaises(DomainError):
            replay([event], {}, cash_mode="complete")

    def test_source_fee_does_not_create_broker_overdraft_on_withdrawal(self):
        opening = funding(id="open", kind="opening_cash", fees=[], source_amount="100")
        withdrawal = funding(id="out", kind="withdrawal", source_amount="95", sequence=1)
        result = replay([opening, withdrawal], {}, cash_mode="complete")
        self.assertEqual(result["cash"]["broker"]["EUR"], "0")

    def test_unknown_fee_payer_fails_closed(self):
        event = funding()
        event["fees"][0]["payer"] = "unclassified"
        with self.assertRaises(DomainError):
            replay([event], {}, cash_mode="complete")
