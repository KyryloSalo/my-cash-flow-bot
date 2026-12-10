"""Typed interest integration; rates below are synthetic, not legal approval."""
import unittest
from decimal import Decimal
from investments.engine import replay
from investments.tests.test_master_policy_cases import calculate
from investments.declaration_validation import declaration_fields


class InterestReplayTests(unittest.TestCase):
    def test_interest_requires_explicit_withholding_not_silent_zero(self):
        from investments.money import DomainError
        event = dict(id='i', kind='interest', account_id='a', trade_date='2026-11-01',
                     currency='UAH', gross='1000', source_country='US', income_class='foreign_interest')
        with self.assertRaises(DomainError):
            replay([event], {})

    def test_missing_fx_and_mixed_dividends_preserve_unknown_vs_zero(self):
        interest = dict(id='i', kind='interest', account_id='a', trade_date='2026-11-01',
                        currency='USD', gross='25', withheld='0', source_country='US',
                        income_class='foreign_interest')
        dividend = dict(id='d', kind='dividend', account_id='a', instrument_id='stock',
                        trade_date='2026-11-02', currency='UAH', gross='100', withheld='0', source_country='US')
        rows = replay([interest, dividend], {})['events']
        tax = calculate(list(rows.values()))
        fields = declaration_fields(tax, {})
        self.assertIsNone(fields['main']['R01010G3'])
        self.assertIsNone(fields['main']['R01010G6'])
        self.assertEqual(Decimal(tax['dividend_pit']), Decimal('9'))
        self.assertIsNone(tax['interest_pit'])
        interest['currency'] = 'UAH'
        rows = replay([interest, dividend], {})['events']
        tax = calculate(list(rows.values()))
        fields = declaration_fields(tax, {})
        self.assertEqual(fields['main']['R01010G3'], '125.00')
        self.assertEqual(fields['main']['R01010G6'], '13.50')
        self.assertIsNone(fields['main']['R010G6'])  # unknown whole-person scope

    def test_typed_interest_reaches_main_with_dated_fx_and_provenance(self):
        event = dict(id='cash-interest', kind='interest', account_id='broker-a',
                     trade_date='2026-11-01', currency='USD', gross='25', withheld='3',
                     withheld_date='2026-11-02', source_country='US',
                     income_class='foreign_interest', source_document_id='synthetic-statement')
        rates = {f'{day}|USD': dict(id=day, value=value, requested_date=day,
                  effective_date=day, source='synthetic-fixture')
                 for day, value in [('2026-11-01','40'), ('2026-11-02','41')]}
        result = replay([event], rates)
        row = result['events']['cash-interest']
        self.assertEqual(Decimal(row['gross_uah']), Decimal('1000'))
        self.assertEqual(Decimal(row['withheld_uah']), Decimal('123'))
        self.assertEqual(row['source_document_id'], 'synthetic-statement')
        self.assertEqual(len(row['rate_snapshots']), 2)
        from investments.policies import get_policy
        blocked = calculate([row], policy=get_policy(2026))
        self.assertIsNone(blocked['total_due'])
        blocked_fields = declaration_fields(blocked, {})
        self.assertIsNone(blocked_fields['main']['R01010G6'])
        self.assertIsNone(blocked_fields['main']['R010G6'])
        tax = calculate([row])
        fields = declaration_fields(tax, dict(domestic_withholding_confirmed=True,
             domestic_pit='0', domestic_levy='0', prior_loss_confirmed=True,
             other_income_confirmed=True, no_other_income=True, foreign_credit_confirmed=True))
        self.assertEqual(fields['main']['R01010G3'], '1000.00')
        self.assertEqual(fields['main']['R01010G6'], '180.00')
        self.assertEqual(fields['main']['R01010G7'], '50.00')
        self.assertEqual(fields['main']['R010G6'], '180.00')
        self.assertFalse(fields['attach_f1'])
