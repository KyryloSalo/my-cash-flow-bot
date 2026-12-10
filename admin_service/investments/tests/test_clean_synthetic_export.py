import unittest,json
from io import BytesIO
from zipfile import ZipFile
from pypdf import PdfReader
from investments.reports import generate_package
class CleanSyntheticExportTests(unittest.TestCase):
    def test_authorized_synthetic_clean_export_has_no_visual_watermarks_and_honest_metadata(self):
        profile={'name':'Ковальчук Назар Олексійович','tax_id':'0000000000','synthetic_no_other_income_deductions_credits':True,'synthetic_clean_export':True}
        with ZipFile(BytesIO(generate_package({'sales':[{'event_id':'S'}]},year=2026,profile=profile,instruments=[]))) as z:
            for name in ('preliminary-main-2026.pdf','preliminary-f1-2026.pdf'):
                reader=PdfReader(BytesIO(z.read(name)))
                self.assertIn('PRELIMINARY','\n'.join(p.extract_text() for p in reader.pages))
                self.assertIn('synthetic',str(reader.metadata).lower())
            proof=json.loads(z.read('preliminary_form_provenance.json'))
            self.assertFalse(proof['filing_ready'])
            self.assertEqual(proof['visual_watermark'],False)
    def test_fictional_address_is_filled_on_main_template(self):
        profile={'name':'Ковальчук Назар Олексійович','tax_id':'0000000000','synthetic_no_other_income_deductions_credits':True,'synthetic_clean_export':True,'city':'Київ','street':'Сонячних Мрій','building':'17','apartment':'42','postal_code':'01001','tax_office':'ГУ ДПС у м. Києві'}
        with ZipFile(BytesIO(generate_package({},year=2026,profile=profile,instruments=[]))) as z:
            text='\n'.join(p.extract_text() for p in PdfReader(BytesIO(z.read('preliminary-main-2026.pdf'))).pages)
            for value in ('Київ','Сонячних Мрій','01001','ГУ ДПС у м. Києві'):
                self.assertIn(value,text)
    def test_stock_partition_is_populated_without_disguising_crypto_as_stock(self):
        result={'sales_result':None,'warnings':[{'code':'unsupported_tax_asset','event_id':'C'}], 'sales':[{'event_id':'C'}], 'supported_stock_calculation':{'f1_gross':'120','f1_cost':'100','sales_result':'20','carry_loss_input':'0','taxable_base':'20','pit':'3.60','levy':'1','levy_base':'20'}}
        with ZipFile(BytesIO(generate_package(result,year=2026,profile={'tax_id':'0000000000'},instruments=[]))) as z:
            proof=json.loads(z.read('preliminary_form_provenance.json'))
            self.assertEqual(proof['filled_values'].get('R001G4'),'120.00')
            self.assertTrue(proof['unresolved_crypto_disposals'])
            self.assertNotIn('R012G3',proof['filled_values'])
    def test_f1_contains_all_fourteen_stock_rows_not_only_first_four(self):
        sales=[{'event_id':str(i),'instrument_id':'A','gross_uah':str(100+i),'f1_cost':'80','result_uah':str(20+i)} for i in range(14)]
        with ZipFile(BytesIO(generate_package({'sales':sales},year=2026,profile={'tax_id':'0000000000'},instruments=[{'id':'A','name':'AAPL','asset_type':'stock','tax_classification':'ordinary_stock','domicile':'US'}]))) as z:
            text='\n'.join(p.extract_text() for p in PdfReader(BytesIO(z.read('user-calculation.pdf'))).pages)
            self.assertIn('113',text)
            self.assertIn('33',text)
            proof=json.loads(z.read('preliminary_form_provenance.json'))
            self.assertEqual(proof['detail_rows_in_f1_pdf'],0)
    def test_unverified_paper_continuation_is_blocked_and_all_rows_preserved(self):
        sales=[{'event_id':f'row-{i}','instrument_id':'A','gross_uah':'123456.78','f1_cost':'98765.43','result_uah':'24691.35'} for i in range(50)]
        with ZipFile(BytesIO(generate_package({'sales':sales},year=2026,profile={'tax_id':'0000000000'},instruments=[{'id':'A','name':'AAPL','asset_type':'stock','tax_classification':'ordinary_stock'}]))) as z:
            self.assertEqual(len(PdfReader(BytesIO(z.read('preliminary-f1-2026.pdf'))).pages),1)
            proof=json.loads(z.read('preliminary_form_provenance.json'))
            self.assertEqual(proof['official_structure_status'],'blocked_unverified_paper_row_expansion')
            text='\n'.join(p.extract_text() for p in PdfReader(BytesIO(z.read('user-calculation.pdf'))).pages)
            for i in range(50): self.assertIn(f'row-{i}',text)
    def test_clean_flag_alone_cannot_remove_default_watermarks(self):
        with ZipFile(BytesIO(generate_package({},year=2026,profile={'tax_id':'1234567890','synthetic_clean_export':True},instruments=[]))) as z:
            reader=PdfReader(BytesIO(z.read('preliminary-main-2026.pdf')))
            self.assertIn('PRELIMINARY',reader.pages[0].extract_text())
