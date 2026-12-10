from io import BytesIO
import re
from unittest import FunctionTestCase
from zipfile import ZipFile
from pypdf import PdfReader
from investments.documents import build_documents

MARKER = re.compile(r'\b(?:H[A-Z0-9_]+|R\d+[A-Z0-9]*|T\d+[A-Z0-9]*)\b')

def test_canonical_financial_binding_uses_confirmed_withholding_and_unknown_scope():
    from investments.documents import _preliminary_financial_values
    r = {'pit':'180','levy':'50','taxable_base':'1000','f1_gross':'2000','f1_cost':'1000',
         'sales_result':'1000','carry_loss_input':'0','dividend_gross':'100','dividend_pit':'9',
         'dividend_levy':'5','foreign_credit':'0'}
    evidence = {'prior_loss_confirmed':True,'domestic_withholding_confirmed':True,
                'domestic_pit':'20','domestic_levy':'10','foreign_credit_confirmed':True,
                'other_income_confirmed':True,'no_other_income':True}
    fields = _preliminary_financial_values(r, evidence)
    assert fields['R042G6'] == '160.00'
    assert fields['R010G6'] == '169.00'
    assert fields['R0211G3'] == '45.00'
    unknown = _preliminary_financial_values(r, {})
    assert 'R042G6' not in unknown
    assert 'R010G3' not in unknown


def test_confirmed_canonical_main_totals_are_printed_and_dividend_only_omits_f1():
    import json
    from investments.documents import _build_preliminary_official
    r = {'sales':[{'event_id':'S'}], 'f1_gross':'538057.93','f1_cost':'405917.78',
         'sales_result':'132140.15','carry_loss_input':'0','taxable_base':'132140.15',
         'pit':'23785.23','levy':'6607.01','dividend_gross':'1204.69',
         'dividend_pit':'108.42','dividend_levy':'60.23','foreign_credit':'0',
         'metadata':{'evaluation_date':'2026-11-16','declaration_evidence':{
             'prior_loss_confirmed':True,'domestic_withholding_confirmed':True,
             'domestic_pit':'0','domestic_levy':'0','foreign_credit_confirmed':True,
             'other_income_confirmed':True,'no_other_income':True}}}
    documents, proof = _build_preliminary_official({'year':2026}, r)
    for key, value in {'R010G3':'133344.84','R012G3':'133344.84','R010G6':'23893.65',
                       'R013G3':'23893.65','R0201G3':'23893.65','R010G7':'6667.24',
                       'R0211G3':'6667.24'}.items():
        assert proof['filled_values'][key] == value
    text = '\n'.join(p.extract_text() for p in PdfReader(BytesIO(documents['main'])).pages)
    for value in ('133344.84','23893.65','6667.24'): assert value in text
    assert proof['evaluation_date'] == '2026-11-16'
    documents, proof = _build_preliminary_official({'year':2026}, {'dividend_gross':'10'})
    assert 'f1' not in documents
    assert 'HD1' not in proof['filled_values']


def test_preview_removes_every_technical_marker_from_pdf_text():
    with ZipFile(BytesIO(build_documents({'sales':[{'event_id':'s'}]}, {'year': 2026, 'name': 'Тест', 'tax_id': '123'}))) as z:
        for kind in ('main', 'f1'):
            text = '\n'.join(p.extract_text() for p in PdfReader(BytesIO(z.read(f'preliminary-{kind}-2026.pdf'))).pages)
            assert not MARKER.findall(text)
            assert not re.findall(r'(?:R\d+[A-Z0-9]*|HNAME|HTIN|HBOS|HD1|HZ[YNU]?)', text)
            assert 'НЕ ДЛЯ ПОДАННЯ' in text


def test_multiple_sales_are_not_a_fake_official_f1_continuation():
    import json
    r = {'sales': [{'instrument_id': 'S', 'gross_uah': '10', 'f1_cost': '7', 'result_uah': '3'} for _ in range(14)],
         'instrument_metadata': {'S': {'asset_type': 'stock', 'tax_classification': 'ordinary_stock', 'name': 'Issuer'}}}
    with ZipFile(BytesIO(build_documents(r, {'year': 2026, 'name': 'Тест'}))) as z:
        text = '\n'.join(p.extract_text() for p in PdfReader(BytesIO(z.read('preliminary-f1-2026.pdf'))).pages)
        assert 'продовження деталізації' not in text
        evidence = json.loads(z.read('preliminary_form_provenance.json'))
        assert evidence['official_structure_status'] == 'blocked_unverified_paper_row_expansion'
        assert evidence['detail_rows_in_f1_pdf'] == 0
        assert 'user-calculation.pdf' in z.namelist()


def test_profile_selections_are_explicit_not_inferred_from_citizenship():
    import json
    profile = {'year': 2026, 'name': 'Тест', 'citizenship': 'UA', 'report_type': 'reporting',
               'tax_residence': 'UA', 'tax_residence_confirmed': True,
               'filling_by': 'self', 'taxpayer_category': 'citizen', 'signer_name': 'Тест',
               'city': 'Львів', 'tax_office': 'Підтверджений орган'}
    with ZipFile(BytesIO(build_documents({'sales':[{'event_id':'s'}]}, profile))) as z:
        e = json.loads(z.read('preliminary_form_provenance.json'))
        assert all(e['filled_values'].get(k) == 'X' for k in ('HZ', 'H01', 'H03', 'H05', 'HD1'))
        assert e['filled_values']['HBOS'] == 'Тест'
        assert e['filled_values']['HCITY'] == 'Львів'
        assert e['filled_values']['HSTI'] == 'Підтверджений орган'
    with ZipFile(BytesIO(build_documents({}, {'year': 2026, 'citizenship': 'UA'}))) as z:
        e = json.loads(z.read('preliminary_form_provenance.json'))
        assert 'H01' not in e['filled_values']


def test_f1_taxpayer_identity_and_role_correct_signer_are_painted():
    from investments.documents import _build_preliminary_official
    for by in ('self', 'representative'):
        profile = {'year': 2026, 'full_name': 'Synthetic Taxpayer', 'tax_id': '0000000000',
                   'filling_by': by, 'representative_name': 'Synthetic Representative'}
        documents, proof = _build_preliminary_official(profile, {'sales': [{'event_id': 's'}]})
        signer = 'Synthetic Representative' if by == 'representative' else 'Synthetic Taxpayer'
        for kind in ('main', 'f1'):
            text = '\n'.join(p.extract_text() for p in PdfReader(BytesIO(documents[kind])).pages)
            assert 'Synthetic Taxpayer' in text
            assert signer in text
        assert proof['filled_values']['HNAME'] == 'Synthetic Taxpayer'
        assert proof['filled_values']['HBOS'] == signer


def test_user_appendix_preserves_evidence_and_last_sale_without_claiming_statement():
    r = {'sales': [{'event_id': 'sale-001', 'instrument_id': 'AIR.PA', 'trade_date': '2026-04-02',
                    'gross_uah': '15714.46', 'f1_cost': '9801.66', 'result_uah': '5912.80',
                    'source_document_id': 'statement-ref', 'nbu_rate': '44.123', 'fees': '2.50',
                    'lot_links': ['buy-2024']}], 'instrument_metadata': {}}
    with ZipFile(BytesIO(build_documents(r, {'year': 2026}))) as z:
        text = '\n'.join(p.extract_text() for p in PdfReader(BytesIO(z.read('user-calculation.pdf'))).pages)
        for value in ('Розрахунок для користувача', 'sale-001', 'statement-ref', '44.123', '2.50', 'buy-2024', '5912.80'):
            assert value in text
        assert 'Наявність виписки не підтверджено' in text


def test_compact_notice_present_even_when_synthetic_clean_requested():
    profile = {'year': 2026, 'tax_id': '0000000000', 'synthetic_clean_export': True,
               'synthetic_no_other_income_deductions_credits': True}
    with ZipFile(BytesIO(build_documents({}, profile))) as z:
        import pymupdf
        d = pymupdf.open(stream=z.read('preliminary-main-2026.pdf'), filetype='pdf')
        for p in d:
            assert 'НЕ ДЛЯ ПОДАННЯ' in p.get_text()
            assert not any(s['size'] > 25 and 'PRELIMINARY' in s['text']
                           for b in p.get_text('dict')['blocks'] if 'lines' in b for l in b['lines'] for s in l['spans'])


def load_tests(loader, tests, pattern):
    for test in (
        test_canonical_financial_binding_uses_confirmed_withholding_and_unknown_scope,
        test_confirmed_canonical_main_totals_are_printed_and_dividend_only_omits_f1,
        test_preview_removes_every_technical_marker_from_pdf_text,
        test_multiple_sales_are_not_a_fake_official_f1_continuation,
        test_profile_selections_are_explicit_not_inferred_from_citizenship,
        test_f1_taxpayer_identity_and_role_correct_signer_are_painted,
        test_user_appendix_preserves_evidence_and_last_sale_without_claiming_statement,
        test_compact_notice_present_even_when_synthetic_clean_requested,
    ):
        tests.addTest(FunctionTestCase(test))
    return tests
