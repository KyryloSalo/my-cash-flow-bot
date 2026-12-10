"""Populated preview regressions; none of these authorize filing."""
from io import BytesIO
import json
import unittest
from zipfile import ZipFile
from pypdf import PdfReader
from investments.reports import generate_package


class PopulatedPreviewTests(unittest.TestCase):
    def test_synthetic_identity_does_not_confirm_missing_tax_evidence(self):
        result = {'taxable_base':'0','pit':'0','levy':'0','dividend_gross':'1204.686',
                  'dividend_pit':'108.42','dividend_levy':'60.23','foreign_credit':'0'}
        profile = {'name':'Synthetic','tax_id':'0000000000','synthetic_no_other_income_deductions_credits':True}
        with ZipFile(BytesIO(generate_package(result,year=2026,profile=profile,instruments=[]))) as archive:
            proof=json.loads(archive.read('preliminary_form_provenance.json'))
            self.assertNotIn('R012G3',proof['filled_values'])
            self.assertNotIn('R018G3',proof['filled_values'])
            self.assertFalse(proof['filing_ready'])

    def test_packaged_docs_truthfully_distinguish_preview_binding_from_certification(self):
        with ZipFile(BytesIO(generate_package({}, year=2026, profile={'tax_id': '0000000000'}, instruments=[]))) as archive:
            self.assertNotIn('офіційні оригінали ще не отримано', archive.read('README.txt').decode())
            provenance = json.loads(archive.read('form_provenance.json'))
            self.assertTrue(provenance['preliminary_runtime_value_binding_implemented'])
            self.assertFalse(provenance['production_certification_verified'])

    def test_synthetic_working_state_recomputed_original_preserved(self):
        from investments.test_export_inputs import synthetic_report_inputs
        data = {'events': [{'id': 'D', 'kind': 'dividend', 'synthetic_demo': True, 'currency': 'UAH',
                            'trade_date': '2026-01-15', 'amount': '10', 'account_id': 'A', 'instrument_id': 'I'}],
                'accounts': [{'id': 'A', 'cash_mode': 'partial'}], 'instruments': [],
                'warnings': [{'code': 'unknown_source_country'}], 'positions': [{'cost_uah': None}]}
        from unittest.mock import patch
        recomputed = {'warnings': [], 'positions': [], 'cash': {}}
        with patch('investments.test_export_inputs.replay', return_value=recomputed):
            result = synthetic_report_inputs(data, {'synthetic_test_assumptions': True, 'history_confirmed': True,
                                            'profile': {'tax_id': '0000000000'}}, enabled=True,
                                            rate_fetcher=lambda *args: {'rate': '1'})
        self.assertEqual(result['original_input_before_assumptions'], data)
        self.assertEqual(result['warnings'], [])
        self.assertEqual(result['positions'], [])
        self.assertEqual(data['warnings'], [{'code': 'unknown_source_country'}])

    def test_known_financial_values_are_bound_to_official_preview(self):
        result = {'f1_gross': '39212.60', 'f1_cost': '44997.68', 'sales_result': '-5785.08',
                  'carry_loss_input': '0', 'taxable_base': '0', 'levy_base': '0', 'pit': '0', 'levy': '0',
                  'dividend_gross': '1204.686', 'dividend_pit': '108.42', 'dividend_levy': '60.23',
                  'dividend_pit_after_credit': '108.42', 'foreign_credit': '0', 'warnings': [], 'sales':[{'event_id':'S'}]}
        package = generate_package(result, year=2026, profile={'name': 'SYNTHETIC Test', 'tax_id': '0000000000'}, instruments=[])
        with ZipFile(BytesIO(package)) as archive:
            evidence = json.loads(archive.read('preliminary_form_provenance.json'))
            self.assertIn('R001G4', evidence['financial_fields_filled'])
            self.assertEqual(evidence['filled_values']['R001G6'], '-5785.08')
            self.assertFalse(evidence['filing_ready'])
            text = '\n'.join(p.extract_text() for p in PdfReader(BytesIO(archive.read('preliminary-f1-2026.pdf'))).pages)
            for value in ('39212.60', '44997.68', '-5785.08'):
                self.assertIn(value, text)
            main = '\n'.join(p.extract_text() for p in PdfReader(BytesIO(archive.read('preliminary-main-2026.pdf'))).pages)
            self.assertIn('1204.69', main)

    def test_f1_detail_rows_show_foreign_type_and_each_actual_sale(self):
        data = {'f1_gross': '100', 'f1_cost': '80', 'sales_result': '20', 'warnings': [],
                'sales': [{'event_id': 'S1', 'instrument_id': 'A', 'gross_uah': '100', 'f1_cost': '80', 'result_uah': '20'}]}
        package = generate_package(data, year=2026, profile={'name': 'Test', 'tax_id': '0000000000'},
                                   instruments=[{'id': 'A', 'name': 'AAPL', 'asset_type': 'stock', 'tax_classification': 'ordinary_stock'}])
        with ZipFile(BytesIO(package)) as archive:
            text = '\n'.join(p.extract_text() for p in PdfReader(BytesIO(archive.read('preliminary-f1-2026.pdf'))).pages)
            self.assertIn('AAPL', text)
            self.assertIn('100.00', text)

    def test_conflicting_levy_base_is_not_silently_mapped_to_printed_formula(self):
        from investments.documents import _preliminary_financial_values
        fields = _preliminary_financial_values({'sales_result': '2000', 'carry_loss_input': '500',
                    'taxable_base': '1500', 'levy_base': '2000', 'pit': '270', 'levy': '100'})
        self.assertNotIn('R005G6', fields)
        self.assertNotIn('R0108G7', fields)

    def test_synthetic_assumptions_cannot_change_real_or_unconfirmed_inputs(self):
        from investments.test_export_inputs import synthetic_report_inputs
        from investments.money import DomainError
        payload = {'synthetic_test_assumptions': True, 'history_confirmed': True, 'profile': {'tax_id': '0000000000'}}
        for enabled, rows in ((False, [{'synthetic_demo': True}]), (True, [{'synthetic_demo': False}]), (True, [])):
            with self.assertRaises(DomainError):
                synthetic_report_inputs({'events': rows}, payload, enabled=enabled)
        data = {'events': [{'synthetic_demo': True}]}
        self.assertIs(synthetic_report_inputs(data, {}), data)

    def test_unsupported_crypto_sales_never_populate_stock_f1(self):
        from investments.documents import _preliminary_financial_values
        fields = _preliminary_financial_values({'f1_gross': '100', 'f1_cost': '10', 'sales_result': None,
                    'sales': [{'event_id': 'CRYPTO'}],
                    'warnings': [{'code': 'unsupported_tax_asset', 'event_id': 'CRYPTO'}]})
        self.assertNotIn('R001G4', fields)
        self.assertNotIn('R001G5', fields)

    def test_unknown_amounts_remain_missing_not_zero(self):
        package = generate_package({'f1_gross': '100', 'f1_cost': None, 'sales_result': None, 'warnings': []},
                                   year=2026, profile={'name': 'Test', 'tax_id': '0000000000'}, instruments=[])
        with ZipFile(BytesIO(package)) as archive:
            evidence = json.loads(archive.read('preliminary_form_provenance.json'))
            self.assertNotIn('R001G5', evidence['financial_fields_filled'])
            self.assertIn('R001G5', evidence['unfilled_financial_fields'])
            self.assertNotIn('R0108G3', evidence['financial_fields_filled'])
