"""Synthetic policy regressions; no broker documents or legal approval are asserted."""
from copy import deepcopy
from decimal import Decimal
import unittest

from investments.tax import annual_tax
from investments.policies import get_policy
from investments.tests.test_master_tax import sale


def income(**extra):
    return {'id': 'interest', 'kind': 'interest', 'trade_date': '2026-11-01',
            'account_id': 'broker-a', 'instrument_id': 'cash', 'currency': 'USD',
            'source_country': 'US', 'income_class': 'foreign_interest',
            'gross_uah': '1000', 'withheld_uah': '150', **extra}


def calculate(rows, year=2026, policy=None, **kwargs):
    # Explicit synthetic decisions exercise the kernel, not production legal approval.
    policy = policy or {**get_policy(year), 'foreign_interest_policy': {
        'status': 'verified-test', 'pit_rate': '0.18', 'levy_rate': '0.05',
        'main_line': '10.10', 'rule_id': 'synthetic-interest-v1'}}
    return annual_tax({'events': {r['id']: r for r in rows}}, year, policy,
                      history_confirmed=True, today='2027-02-01',
                      carry_loss='0', carry_loss_confirmed=True, **kwargs)


def ovdp(**extra):
    return sale('ovdp', '100000', '90000', asset_type='bond', tax_classification='ua_ovdp',
                source_document_id='synthetic-statement',
                instrument_identity={'instrument_id': 'ovdp', 'isin': 'UA4000227045',
                    'issuer_country': 'UA', 'issuer_type': 'ministry_of_finance',
                    'security_type': 'domestic_government_bond',
                    'document_id': 'synthetic-identity', 'review_status': 'confirmed'}, **extra)


def ovdp_policy():
    return {**get_policy(2026), 'ovdp_exemption_policy': {
        'status': 'verified-test', 'rule_id': 'synthetic-ovdp-sale-v1',
        'operations': ['sell'], 'pit_exempt': True, 'levy_exempt': True}}


class MasterPolicyCases(unittest.TestCase):
    def test_unresolved_corporate_action_blocks_aggregate_after_cross_account_transfer(self):
        # The current action model cannot reconcile downstream transferred lots.
        action = {'id': 'merger', 'kind': 'unsupported_corporate_action',
                  'trade_date': '2026-10-01', 'account_id': 'broker-other', 'instrument_id': 'ordinary'}
        self.assertIsNone(calculate([action, sale('ordinary', '10000', '5000')])['total_due'])

    def test_foreign_interest_year_rates_are_explicit_not_copied_from_dividends(self):
        row = income(trade_date='2025-11-01')
        policy = {**get_policy(2025), 'foreign_interest_policy': {
            'status': 'verified-test', 'pit_rate': '0.02', 'levy_rate': '0.01',
            'main_line': '10.10', 'rule_id': 'synthetic-different-year'}}
        tax = calculate([row], year=2025, policy=policy)
        self.assertEqual(Decimal(tax['total_due']), Decimal('30'))
        self.assertIsNone(calculate([row], year=2025, policy=get_policy(2025))['total_due'])

    def test_interest_requires_country_currency_and_income_class(self):
        for field, value in [('source_country', None), ('source_country', 'UA'),
                             ('currency', None), ('income_class', 'cashback')]:
            with self.subTest(field=field, value=value):
                tax = calculate([income(**{field: value})])
                self.assertIsNone(tax['total_due'])
                self.assertIn('unsupported_income_type', [w['code'] for w in tax['warnings']])

    def test_missing_interest_gross_or_rate_is_not_zero(self):
        self.assertIsNone(calculate([income(gross_uah=None)])['total_due'])
        row = income()
        tax = calculate([row])
        self.assertEqual(tax['foreign_income_main']['line'], '10.10')
        self.assertEqual(Decimal(tax['foreign_income_main']['gross_uah']), Decimal('1000'))
        self.assertEqual(Decimal(tax['foreign_income_main']['pit']), Decimal('180'))
        self.assertEqual(Decimal(tax['foreign_income_main']['levy']), Decimal('50'))

    def test_interest_documented_credit_caps_only_same_income_pit_not_levy(self):
        tax = calculate([income(withheld_uah='500', credit_status='confirmed',
                              credit_document_id='synthetic-certificate', credit_limit_uah='120',
                              credit_country_eligible=True)])
        self.assertEqual(Decimal(tax['foreign_credit']), Decimal('120'))
        self.assertEqual(Decimal(tax['total_due']), Decimal('110'))
        self.assertEqual(Decimal(tax['interest_levy']), Decimal('50'))
        missing_document = calculate([income(credit_status='confirmed')])
        self.assertEqual(Decimal(missing_document['foreign_credit']), Decimal('0'))
        self.assertFalse(missing_document['complete'])
        self.assertIn('unconfirmed_foreign_credit', [w['code'] for w in missing_document['warnings']])

    def test_other_bonds_and_ticker_labels_are_never_ovdp_evidence(self):
        for mutate in ('foreign_bond', 'corporate_bond', 'ticker_only', 'missing_statement', 'missing_identity', 'mismatched_instrument'):
            with self.subTest(mutate=mutate):
                row = ovdp()
                if mutate == 'foreign_bond':
                    row['instrument_identity']['issuer_country'] = 'US'
                elif mutate == 'corporate_bond':
                    row['instrument_identity']['security_type'] = 'corporate_bond'
                elif mutate == 'ticker_only':
                    row['instrument_identity'] = {}
                    row['ticker'] = 'OVDP'
                elif mutate == 'missing_statement':
                    row['source_document_id'] = None
                elif mutate == 'missing_identity':
                    row['instrument_identity']['document_id'] = None
                else:
                    row['instrument_identity']['instrument_id'] = 'another-security'
                tax = calculate([row], policy=ovdp_policy())
                self.assertEqual(tax['excluded_sales'], [])
                self.assertIsNone(tax['total_due'])

    def test_authoritative_instrument_metadata_overrides_row_claims(self):
        row = ovdp()
        tax = calculate([row], policy=ovdp_policy(), instruments=[{
            'id': 'ovdp', 'asset_type': 'bond', 'tax_classification': 'corporate_bond'}])
        self.assertEqual(tax['excluded_sales'], [])
        self.assertIsNone(tax['total_due'])

    def test_ovdp_loss_never_offsets_ordinary_gain_and_excluded_rows_remain_auditable(self):
        row = ovdp()
        row['principal_cost_uah'] = row['cost_uah'] = '120000'
        tax = calculate([row, sale('ordinary', '10000', '5000')], policy=ovdp_policy())
        self.assertEqual(Decimal(tax['sales_result']), Decimal('5000'))
        self.assertEqual(Decimal(tax['annual_sales_gross']), Decimal('110000'))
        self.assertEqual(Decimal(tax['carry_loss_next']), Decimal('0'))
        self.assertEqual(Decimal(tax['total_due']), Decimal('1150'))
        only = calculate([row], policy=ovdp_policy())
        self.assertEqual(only['sales'], [])
        self.assertEqual(Decimal(only['f1_gross']), Decimal('0'))
        self.assertEqual(Decimal(only['total_due']), Decimal('0'))

    def test_ovdp_coupon_is_not_claimed_supported_by_sale_policy(self):
        row = ovdp()
        row['kind'] = 'interest'
        row['income_class'] = 'ua_ovdp_coupon'
        self.assertIsNone(calculate([row], policy=ovdp_policy())['total_due'])

    def test_repeat_calculation_preserves_input_and_document_provenance(self):
        rows = [income(), ovdp()]
        before = deepcopy(rows)
        policy = ovdp_policy()
        policy['foreign_interest_policy'] = {'status': 'verified-test', 'pit_rate': '0.18',
            'levy_rate': '0.05', 'main_line': '10.10', 'rule_id': 'synthetic-interest-v1'}
        one = calculate(rows, policy=policy)
        self.assertEqual(one, calculate(rows, policy=policy))
        self.assertEqual(rows, before)
        self.assertEqual(one['excluded_sales'][0]['instrument_identity'], rows[1]['instrument_identity'])
        rows[0]['gross_uah'] = '2000'
        self.assertNotEqual(one['total_due'], calculate(rows, policy=policy)['total_due'])

    def test_unclassified_interest_does_not_publish_zero_foreign_income(self):
        row = income()
        del row['income_class']
        tax = calculate([row])
        self.assertIsNone(tax['total_due'])
        self.assertIsNone(tax['interest_gross'])
        self.assertIsNone(tax['foreign_income_main']['gross_uah'])
        self.assertIsNone(tax['foreign_income_main']['pit'])

    def test_policy_snapshot_identifies_new_rules_and_keeps_unverified_law_disabled(self):
        policy = get_policy(2026)
        self.assertEqual(policy['id'], 'ua-investments-2026-preliminary-v7')
        self.assertEqual(policy['foreign_interest_policy']['status'], 'blocked_primary_statute_verification')
        self.assertEqual(policy['ovdp_exemption_policy']['status'], 'blocked_primary_statute_verification')
        self.assertEqual(calculate([])['calculation_version'], 'annual-tax-v2')
        self.assertIsNone(calculate([income()], policy=policy)['total_due'])
        self.assertIsNone(calculate([ovdp()], policy=policy)['total_due'])

    def test_unresolved_corporate_action_does_not_leave_a_numeric_tax_total(self):
        action = {'id': 'merger', 'kind': 'unsupported_corporate_action',
                  'trade_date': '2026-10-01', 'account_id': 'broker-a', 'instrument_id': 'ordinary'}
        tax = calculate([action, sale('ordinary', '10000', '5000')])
        self.assertIsNone(tax['total_due'])
        self.assertIsNone(tax['sales_result'])
        self.assertIn('unsupported_corporate_action', [w['code'] for w in tax['warnings']])

    def test_documented_ovdp_sale_is_excluded_without_ordinary_tax_or_loss_offset(self):
        tax = calculate([ovdp(), sale('ordinary', '10000', '5000')], policy=ovdp_policy())
        self.assertEqual(Decimal(tax['sales_result']), Decimal('5000'))
        self.assertEqual([r['event_id'] for r in tax['sales']], ['ordinary'])
        excluded = tax['excluded_sales'][0]
        self.assertEqual(excluded['event_id'], 'ovdp')
        self.assertEqual(excluded['exclusion_reason'], 'documented_ua_ovdp')
        self.assertEqual(excluded['source_document_id'], 'synthetic-statement')
        self.assertEqual(Decimal(tax['total_due']), Decimal('1150'))

    def test_foreign_interest_is_independent_gross_income_not_dividend(self):
        tax = calculate([income()])
        self.assertEqual(Decimal(tax['total_due']), Decimal('230'))
        self.assertEqual(Decimal(tax['interest_gross']), Decimal('1000'))
        self.assertEqual(Decimal(tax['interest_pit']), Decimal('180'))
        self.assertEqual(Decimal(tax['interest_levy']), Decimal('50'))
        self.assertEqual(Decimal(tax['dividend_gross']), Decimal('0'))
        self.assertEqual(Decimal(tax['foreign_credit']), Decimal('0'))
        self.assertEqual(tax['interest'][0]['source_country'], 'US')
        self.assertEqual(tax['interest'][0]['currency'], 'USD')
        self.assertEqual(Decimal(tax['foreign_withheld']), Decimal('150'))
        self.assertFalse(tax['filing_ready'])
