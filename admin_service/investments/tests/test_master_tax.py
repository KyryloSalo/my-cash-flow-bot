"""Master TZ conditional fixtures: not the complete live person (crypto excluded)."""
from decimal import Decimal
import unittest
from investments.tax import annual_tax
from investments.tests.test_engine import POLICY


def sale(identifier, gross, cost, **extra):
    return {'id': identifier, 'kind': 'sell', 'trade_date': '2026-11-01',
            'account_id': 'broker-a', 'instrument_id': identifier,
            'gross_uah': gross, 'principal_cost_uah': cost, 'cost_uah': cost,
            'direct_fee_uah': '0', 'allocations': [], **extra}


def calculate(rows, **kwargs):
    return annual_tax({'events': {r['id']: r for r in rows}}, 2026,
                      {**POLICY, 'allow_direct_fees': False},
                      history_confirmed=True, today='2027-02-01',
                      carry_loss='0', carry_loss_confirmed=True, **kwargs)


class MasterRoundingTests(unittest.TestCase):
    def test_qa18_19_21_24_filing_requires_explicit_evidence(self):
        from investments.declaration_validation import validate_declaration
        verdict = validate_declaration({'year': 2026, 'warnings': []}, {}, {}, today='2026-11-16')
        self.assertFalse(verdict['filing_ready'])
        for code in ('unfinished_year', 'residence_unconfirmed', 'prior_loss_unconfirmed',
                     'other_income_unconfirmed', 'legal_approval_missing'):
            self.assertIn(code, verdict['blockers'])


    def test_qa17_confirmed_domestic_withholding_reduces_only_due(self):
        from investments.declaration_validation import declaration_fields
        tax = calculate([sale('sale', '100000', '20000')])
        fields = declaration_fields(tax, {'domestic_withholding_confirmed': True,
                                         'domestic_pit': '1000', 'domestic_levy': '200'})
        self.assertEqual(fields['f1']['R042G6'], '13400.00')
        self.assertEqual(fields['f1']['R052G6'], '3800.00')
        self.assertEqual(fields['main']['R0108G6'], '13400.00')

    def test_unknown_domestic_withholding_is_not_confirmed_zero(self):
        from investments.declaration_validation import declaration_fields
        fields = declaration_fields(calculate([sale('sale', '10000', '2000')]), {})
        self.assertIsNone(fields['f1']['R041G6'])
        self.assertIsNone(fields['f1']['R042G6'])

    def test_qa11_exempt_annual_sales_excluded_from_f1_not_erased_from_audit(self):
        tax = annual_tax({'events': {'s':sale('s','4500','1000')}}, 2026,
                         {**POLICY,'exempt_sales_threshold':'4660'},history_confirmed=True,
                         today='2027-01-01',carry_loss='0',carry_loss_confirmed=True)
        self.assertTrue(tax['exempt_sales'])
        self.assertEqual(tax['sales'], [])
        self.assertEqual(tax['excluded_sales'][0]['event_id'], 's')
        self.assertEqual(Decimal(tax['f1_gross']), Decimal('0'))

    def test_qa11_exemption_requires_all_accounts_confirmation(self):
        tax = annual_tax({'events': {'s': sale('s','4500','1000')}}, 2026,
                         {**POLICY, 'exempt_sales_threshold': '4660'},
                         history_confirmed=False, today='2027-01-01',
                         carry_loss='0', carry_loss_confirmed=True)
        self.assertFalse(tax['exempt_sales'])
        self.assertEqual(Decimal(tax['pit']), Decimal('630'))

    def test_qa12_annual_threshold_not_per_trade(self):
        tax = annual_tax({'events': {str(i):sale(str(i),'4000','1000') for i in range(2)}},
                         2026, {**POLICY,'exempt_sales_threshold':'4660'},
                         history_confirmed=True,today='2027-01-01',carry_loss='0',carry_loss_confirmed=True)
        self.assertFalse(tax['exempt_sales'])
        self.assertEqual(Decimal(tax['pit']),Decimal('1080'))

    def test_export_contains_fail_closed_annual_validation(self):
        import json
        from io import BytesIO
        from zipfile import ZipFile
        from investments.reports import generate_package
        from investments.tests.test_reports import fixture
        with ZipFile(BytesIO(generate_package(fixture(), year=2026, profile={}, instruments=[]))) as archive:
            manifest = json.loads(archive.read('metadata.json'))
            self.assertFalse(manifest['declaration_validation']['filing_ready'])
            self.assertIn('legal_approval_missing', manifest['declaration_validation']['blockers'])
            self.assertIn('declaration_fields', manifest)

    def test_zero_prior_loss_needs_its_own_confirmation(self):
        tax = annual_tax({'events':{'s':sale('s','10000','2000')}},2026,POLICY,
                         history_confirmed=True,today='2027-01-01',carry_loss='0',carry_loss_confirmed=False)
        self.assertFalse(tax['complete'])
        self.assertIn('unconfirmed_carry_loss',[w['code'] for w in tax['warnings']])

    def test_qa15_interest_is_not_silently_dividend_taxed_or_ignored(self):
        tax = calculate([{'id':'interest','kind':'interest','trade_date':'2026-11-01',
                          'account_id':'broker-a','instrument_id':'cash','gross_uah':'1000'}])
        self.assertIsNone(tax['total_due'])
        self.assertIn('unsupported_income_type', [w['code'] for w in tax['warnings']])

    def test_qa03_calculation_keeps_50_500_5000_rows(self):
        for count in (50,500,5000):
            with self.subTest(count=count):
                tax = calculate([sale(str(i),'10.004','5.005') for i in range(count)])
                self.assertEqual(len(tax['sales']),count)
                self.assertEqual(Decimal(tax['sales_result']),Decimal('4.99')*count)

    def test_qa09_prior_loss_and_qa10_negative_result(self):
        tax = annual_tax({'events':{'s':sale('s','10000','2000')}},2026,POLICY,
                         history_confirmed=True,today='2027-01-01',carry_loss='20000',carry_loss_confirmed=True)
        self.assertEqual(Decimal(tax['taxable_base']),Decimal('0'))
        self.assertEqual(Decimal(tax['carry_loss_next']),Decimal('12000'))
        tax = calculate([sale('s','1000','3000')])
        self.assertEqual(Decimal(tax['pit']),Decimal('0'))
        self.assertEqual(Decimal(tax['levy']),Decimal('0'))
        self.assertEqual(Decimal(tax['carry_loss_next']),Decimal('2000'))

    def test_qa16_dividend_only_has_no_f1(self):
        from investments.declaration_validation import declaration_fields
        tax = calculate([{'id':'d','kind':'dividend','trade_date':'2026-11-01',
                          'account_id':'broker-a','instrument_id':'share','gross_uah':'1000',
                          'withheld_uah':'150','source_country':'US'}])
        self.assertFalse(declaration_fields(tax,{})['attach_f1'])
        self.assertEqual(Decimal(tax['dividend_pit']),Decimal('90'))
        self.assertEqual(Decimal(tax['dividend_levy']),Decimal('50'))
        self.assertEqual(Decimal(tax['foreign_credit']),Decimal('0'))

    def test_qa26_repeat_calculation_and_lot_edit_recalculate(self):
        from copy import deepcopy
        rows=[sale('s','10000','2000')]
        before=deepcopy(rows)
        first=calculate(rows)
        self.assertEqual(first,calculate(rows))
        self.assertEqual(rows,before)
        rows[0]['principal_cost_uah']='3000'
        self.assertEqual(Decimal(calculate(rows)['sales_result']),Decimal('7000'))
        self.assertEqual(Decimal(first['sales_result']),Decimal('8000'))

    def test_qa02_display_columns_define_air_result(self):
        tax = calculate([sale('AIR.PA', '15714.464', '9801.655')])
        self.assertEqual(Decimal(tax['sales'][0]['result_uah']), Decimal('5912.80'))
        self.assertEqual(Decimal(tax['sales_result']), Decimal('5912.80'))

    def test_qa01_all_fourteen_conditional_rows(self):
        pairs = [('8514.74','6468.54'),('18373.90','12937.08'),('4481.44','19405.62'),
                 ('7842.52','6037.30'),('26881.33','15079.47'),('709.25','46397.52'),
                 ('102026.08','37733.15'),('53180.04','25874.16'),('83294.77','45279.78'),
                 ('72829.89','29108.43'),('67180.31','26952.25'),('15714.464','9801.655'),
                 ('36341.01','18111.91'),('40688.19','106730.91')]
        rows = [sale(str(i),g,c) for i,(g,c) in enumerate(pairs)]
        rows.append({'id':'div','kind':'dividend','trade_date':'2026-11-01',
                     'account_id':'broker-a','instrument_id':'dividend-security','gross_uah':'1204.69',
                     'withheld_uah':'0','source_country':'US'})
        tax = calculate(rows)
        from investments.declaration_validation import declaration_fields
        fields = declaration_fields(tax, {'prior_loss_confirmed':True,
                      'domestic_withholding_confirmed':True,'domestic_pit':'0','domestic_levy':'0',
                      'foreign_credit_confirmed':True,'other_income_confirmed':True,'no_other_income':True})
        for key, expected in [('R010G3','133344.84'),('R010G6','23893.65'),('R010G7','6667.24'),
                              ('R012G3','133344.84'),('R013G3','23893.65'),('R0201G3','23893.65'),
                              ('R0211G3','6667.24')]:
            self.assertEqual(fields['main'][key],expected,key)
        self.assertEqual(Decimal(tax['total_due']),Decimal('30560.89'))
        for key, expected in [('f1_gross','538057.93'),('f1_cost','405917.78'),
                              ('sales_result','132140.15'),('pit','23785.23'),('levy','6607.01')]:
            self.assertEqual(Decimal(tax[key]), Decimal(expected), key)
        self.assertEqual(sum(Decimal(r['result_uah']) for r in tax['sales']), Decimal(tax['sales_result']))
