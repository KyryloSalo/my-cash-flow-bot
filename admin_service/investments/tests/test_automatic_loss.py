import unittest
from decimal import Decimal
from investments.tax import annual_tax
from investments.policy_definitions import policy_for_year
from investments.engine import replay
from investments.tests.test_engine import trade, rate

class AutomaticLossTests(unittest.TestCase):
    def test_prior_year_loss_is_derived_without_manual_amount(self):
        events = [trade('b', 'buy', '2025-01-01', '10', '100', '0'),
                  trade('s', 'sell', '2025-02-01', '5', '50', '0'),
                  trade('s2', 'sell', '2026-01-01', '5', '150', '0')]
        rates = {**rate('2025-01-01', 'USD', '40'), **rate('2025-02-01', 'USD', '40'), **rate('2026-01-01', 'USD', '40')}
        calculation = annual_tax(replay(events, rates), 2026, policy_for_year(2026), history_confirmed=True, today='2026-11-16', carry_loss=None)
        self.assertEqual(Decimal(calculation['carry_loss_input']), Decimal('10000'))
        self.assertEqual(Decimal(calculation['taxable_base']), Decimal('0'))
        self.assertEqual(calculation['carry_loss_source'], 'confirmed_ledger')
        self.assertFalse(calculation['filing_ready'])

    def test_missing_historical_fx_does_not_become_zero_loss(self):
        events = [trade('b', 'buy', '2025-01-01', '10', '100', '0'), trade('s', 'sell', '2025-02-01', '5', '50', '0')]
        calculation = annual_tax(replay(events, {}), 2026, policy_for_year(2026), history_confirmed=True, today='2026-11-16', carry_loss=None)
        self.assertIsNone(calculation['carry_loss_input'])
        self.assertIsNone(calculation['taxable_base'])
        self.assertIn('automatic_carry_loss_incomplete', [w['code'] for w in calculation['warnings']])

    def test_unconfirmed_preledger_history_is_unknown_not_zero(self):
        calculation = annual_tax(replay([], {}), 2026, policy_for_year(2026), history_confirmed=False, today='2026-11-16')
        self.assertIsNone(calculation['carry_loss_input'])
        self.assertIsNone(calculation['taxable_base'])

    def test_invalid_replay_keeps_domain_error_contract(self):
        from investments.money import DomainError
        with self.assertRaises(DomainError):
            annual_tax({}, 2026, policy_for_year(2026), today='2026-11-16')
