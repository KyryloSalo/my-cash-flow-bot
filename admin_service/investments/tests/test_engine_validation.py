"""Adversarial validation and conservation contracts for the Decimal engine."""
from decimal import Decimal
import unittest

from investments.engine import DomainError, replay


def rate(day, currency, value):
    return {f"{day}|{currency}": {
        "value": value,
        "requested_date": day,
        "effective_date": day,
        "source": "synthetic-test",
        "id": f"{day}-{currency}",
    }}


def event(identifier, kind, day, sequence=1, **fields):
    return {
        "id": identifier,
        "kind": kind,
        "trade_date": day,
        "sequence": sequence,
        "account_id": "broker-a",
        "currency": "USD",
        **fields,
    }


def trade(identifier, kind, day, quantity, price, fee="0", sequence=1, **fields):
    return event(
        identifier,
        kind,
        day,
        sequence=sequence,
        instrument_id="security-1",
        quantity=quantity,
        price=price,
        fees=[{
            "amount": fee,
            "currency": "USD",
            "category": "broker",
            "capitalizable": True,
            "paid_date": day,
        }],
        **fields,
    )


RATES = {
    **rate("2025-01-01", "USD", "40"),
    **rate("2025-02-01", "USD", "42"),
}


class EngineValidationTests(unittest.TestCase):
    def assertDomainError(self, events, rates=RATES, *, code=None, **kwargs):
        with self.assertRaises(DomainError) as caught:
            replay(events, rates, **kwargs)
        if code is not None:
            self.assertEqual(caught.exception.code, code)

    def test_duplicate_event_ids_are_rejected_before_replay(self):
        buy = trade("same", "buy", "2025-01-01", "1", "100")
        self.assertDomainError([buy, dict(buy)], code="duplicate_event")

    def test_invalid_date_and_sequence_are_rejected(self):
        self.assertDomainError([
            trade("bad-date", "buy", "2025-02-30", "1", "100"),
        ], code="invalid_date")
        self.assertDomainError([
            trade("bad-sequence", "buy", "2025-01-01", "1", "100", sequence=-1),
        ], code="invalid_sequence")

    def test_float_and_nonfinite_money_inputs_are_rejected(self):
        for field in ("quantity", "price"):
            for value in (1.1, "NaN", "sNaN", "Infinity", "-Infinity"):
                with self.subTest(field=field, value=value):
                    candidate = trade("bad", "buy", "2025-01-01", "1", "100")
                    candidate[field] = value
                    self.assertDomainError([candidate])

    def test_nonfinite_rate_is_rejected(self):
        self.assertDomainError([
            trade("b", "buy", "2025-01-01", "1", "100"),
        ], {**rate("2025-01-01", "USD", "NaN")})

    def test_third_currency_fee_requires_its_own_rate_and_does_not_mix_cash(self):
        buy = trade("b", "buy", "2025-01-01", "1", "100")
        buy["fees"] = [{
            "amount": "2", "currency": "EUR", "category": "broker",
            "capitalizable": True, "paid_date": "2025-01-01",
        }]
        pending = replay([buy], {**RATES})
        self.assertIsNone(pending["positions"][0]["cost_uah"])
        self.assertTrue(pending["warnings"])
        result = replay([buy], {**RATES, **rate("2025-01-01", "EUR", "43")})
        self.assertEqual(Decimal(str(result["cash"]["broker-a"]["USD"])), Decimal("-100"))
        self.assertEqual(Decimal(str(result["cash"]["broker-a"]["EUR"])), Decimal("-2"))
        self.assertEqual(Decimal(str(result["positions"][0]["cost_uah"])), Decimal("4086"))

    def test_missing_sale_fx_is_pending_and_never_today_or_zero(self):
        buy = trade("b", "buy", "2025-01-01", "1", "100")
        sell = trade("s", "sell", "2025-02-01", "1", "120")
        result = replay([buy, sell], {"2025-01-01|USD": RATES["2025-01-01|USD"]})
        self.assertIsNone(result["events"]["s"]["gross_uah"])
        self.assertIsNone(result["events"]["s"]["net_uah"])
        self.assertIsNone(result["events"]["s"]["profit_uah"])

    def test_same_day_unknown_economic_order_is_rejected_not_uuid_sorted(self):
        buy = trade("z-buy", "buy", "2025-01-01", "1", "100")
        sell = trade("a-sell", "sell", "2025-01-01", "1", "100")
        self.assertDomainError([sell, buy], code="ambiguous_order")

    def test_same_day_explicit_sequence_allows_independent_events(self):
        deposit = event("deposit", "deposit", "2025-01-01", sequence=1, amount="100")
        withdrawal = event("withdraw", "withdrawal", "2025-01-01", sequence=2, amount="40")
        result = replay([withdrawal, deposit], RATES)
        self.assertEqual(Decimal(str(result["cash"]["broker-a"]["USD"])), Decimal("60"))

    def test_opening_basis_and_transfer_preserve_cost_and_origin(self):
        opening = event(
            "opening", "opening_position", "2025-01-01",
            instrument_id="security-1", quantity="2", acquired_date="2024-01-01",
            cost="200", cost_known=True,
        )
        move = event(
            "move", "position_transfer", "2025-02-01",
            instrument_id="security-1", quantity="1", destination_account_id="broker-b",
        )
        result = replay([opening, move], RATES)
        moved = [lot for lot in result["lots"] if lot["account_id"] == "broker-b"][0]
        self.assertEqual(moved["buy_id"], "opening")
        self.assertEqual(moved["acquired_date"], "2024-01-01")
        self.assertEqual(
            sum(Decimal(str(position["cost_currency"])) for position in result["positions"]),
            Decimal("200"),
        )

    def test_buy_sell_conservation_is_exact_across_partial_sales(self):
        events = [trade("b", "buy", "2025-01-01", "0.3", "100", "0.01")]
        for index in range(3):
            events.append(trade(
                f"s{index}", "sell", "2025-02-01", "0.1", "110",
                sequence=index + 1,
            ))
        result = replay(events, RATES)
        self.assertEqual(Decimal(str(result["positions"][0]["quantity"])), Decimal("0"))
        self.assertEqual(
            sum(Decimal(str(result["events"][f"s{i}"]["cost_uah"])) for i in range(3)),
            Decimal("1200.4"),
        )


if __name__ == "__main__":
    unittest.main()
