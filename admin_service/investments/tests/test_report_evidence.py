"""Package -> actual archived PDF provenance must share canonical evidence."""
from io import BytesIO
import json
import unittest
from zipfile import ZipFile
from pypdf import PdfReader
from investments.reports import generate_package
from investments.tests.test_reports import fixture

class ReportEvidenceTests(unittest.TestCase):
    def test_manifest_and_pdf_share_confirmed_and_unknown_field_maps(self):
        result = {**fixture(), 'year': 2026, 'taxable_base': '250', 'carry_loss_input': '50',
                  'pit': '45', 'levy': '12.50'}
        evidence = {'prior_loss_confirmed': True, 'prior_loss': '50',
                    'domestic_withholding_confirmed': True, 'domestic_pit': '20', 'domestic_levy': '2',
                    'other_income_confirmed': True, 'no_other_income': True, 'foreign_credit_confirmed': True}
        for supplied in (evidence, {}):
            with self.subTest(confirmed=bool(supplied)):
                content = generate_package(result, year=2026, profile={'name': 'Package Taxpayer', 'tax_id': '1234567890'},
                    instruments=[], metadata={'declaration_evidence': supplied, 'evaluation_date': '2026-11-16'})
                with ZipFile(BytesIO(content)) as archive:
                    manifest = json.loads(archive.read('metadata.json'))
                    proof = json.loads(archive.read('preliminary_form_provenance.json'))
                    fields = manifest['declaration_fields']
                    for key in ('R002G6', 'R041G6', 'R042G6'):
                        value = fields['f1'][key]
                        self.assertEqual(proof['filled_values'].get(key), value)
                    for key in ('R010G3', 'R013G3', 'R0201G3', 'R0211G3'):
                        self.assertEqual(proof['filled_values'].get(key), fields['main'][key])
                    self.assertEqual(proof['evaluation_date'], '2026-11-16')
                    self.assertFalse(manifest['filing_ready'])
                    if supplied:
                        text = '\n'.join(p.extract_text() for p in PdfReader(BytesIO(archive.read('preliminary-main-2026.pdf'))).pages)
                        self.assertIn(fields['main']['R013G3'], text)
