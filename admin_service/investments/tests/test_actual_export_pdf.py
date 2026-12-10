"""Synthetic 36-event package-layout regression; no captured or live export data.

Only report structure is exercised: these invented rows are not a tax scenario.
"""
import json
from copy import deepcopy
from io import BytesIO
from functools import partial
from unittest import FunctionTestCase
from zipfile import ZipFile
from pypdf import PdfReader
from investments.policies import get_policy
from investments.reports import generate_package


def synthetic_snapshot():
    """Build fresh deterministic layout inputs without I/O, DB, or real identities."""
    instruments = [
        {'id': 'SYNTH-STOCK', 'name': 'Synthetic layout stock', 'asset_type': 'stock'},
        {'id': 'SYNTH-OTHER', 'name': 'Synthetic layout crypto', 'asset_type': 'crypto'},
    ]
    sales = [
        {'event_id': f'SYNTH-SALE-{i:03}',
         'instrument_id': 'SYNTH-STOCK' if i <= 14 else 'SYNTH-OTHER',
         'account_id': 'SYNTH-ACCOUNT', 'gross_uah': '100.00',
         'acquisition_cost_uah': None, 'f1_cost': None, 'result_uah': None,
         'allocations': []}
        for i in range(1, 18)
    ]
    events = {
        row['event_id']: {'id': row['event_id'], 'kind': 'sell',
                          'instrument_id': row['instrument_id'], 'trade_date': '2026-02-02'}
        for row in sales
    }
    events.update({
        f'SYNTH-BUY-{i:03}': {'id': f'SYNTH-BUY-{i:03}', 'kind': 'buy',
                              'instrument_id': 'SYNTH-STOCK', 'trade_date': '2026-01-02'}
        for i in range(1, 20)
    })
    return {
        'result': {'year': 2026, 'status': 'preliminary', 'events': events,
                   'sales': sales, 'dividends': [], 'sales_result': None,
                   'f1_cost': None, 'total_due': None,
                   'warnings': [{'code': 'synthetic_layout_only', 'blocking': True,
                                 'message': 'Synthetic layout inputs; classification unconfirmed'}]},
        'profile': {'name': 'SYNTHETIC Layout Test', 'tax_id': '0000000000'},
        'instruments': instruments,
        'metadata': {'synthetic': True, 'source': 'deterministic_layout_generator',
                     'generated_at': '2026-03-01T00:00:00+00:00',
                     'evaluation_date': '2026-03-01', 'history_confirmed': False,
                     'ordinary_classification_confirmed': False},
        'policy': get_policy(2026),
    }

def package(snapshot):
    return generate_package(snapshot['result'], year=2026, profile=snapshot['profile'],
                            instruments=snapshot['instruments'], metadata=snapshot['metadata'],
                            policy_snapshot=snapshot['policy'])

def test_synthetic_partial_snapshot_multisale_status_and_rows():
    s = synthetic_snapshot()
    assert s == synthetic_snapshot()  # deterministic, independently constructed inputs
    assert s['metadata']['synthetic'] is True
    before = deepcopy(s)
    assert len(s['result']['events']) == 36
    stock_ids = {i['id'] for i in s['instruments'] if i['asset_type'] == 'stock'}
    sales = s['result']['sales']
    stocks = [r for r in sales if r['instrument_id'] in stock_ids]
    assert len(stocks) == 14 and len(sales) == 17
    assert all(r['result_uah'] is None for r in sales)
    with ZipFile(BytesIO(package(s))) as z:
        p = json.loads(z.read('preliminary_form_provenance.json'))
        m = json.loads(z.read('metadata.json'))
        assert p['official_structure_status'] == 'blocked_unverified_paper_row_expansion'
        assert p['source_stock_sale_rows'] == 14
        assert p['source_sale_rows'] == 17
        assert p['detail_rows_in_f1_pdf'] == 0
        assert p['detail_rows'] == []  # unconfirmed classifications remain unconfirmed
        assert p['canonical_backend_fields'] == m['declaration_fields']
        assert not p['filing_ready'] and not m['filing_ready']
        text = '\n'.join(page.extract_text() for page in PdfReader(BytesIO(z.read('user-calculation.pdf'))).pages)
        assert all(r['event_id'] in text for r in sales)
        assert json.loads(z.read('snapshot.json'))['result'] == s['result']
    assert s == before

def check_source_row_count_not_classification_filter_controls_structure(count):
    s = synthetic_snapshot()
    row = s['result']['sales'][0]
    s['result']['sales'] = [dict(row, event_id=f'LAYOUT-{i:03}') for i in range(count)]
    with ZipFile(BytesIO(package(s))) as z:
        p = json.loads(z.read('preliminary_form_provenance.json'))
        assert p['source_stock_sale_rows'] == count
        assert p['official_structure_status'] == ('blocked_unverified_paper_row_expansion' if count > 1 else 'archived_single_row_preview')
        assert p['detail_rows_in_f1_pdf'] == 0
        assert ('preliminary-f1-2026.pdf' in z.namelist()) == bool(count)
        assert not p['filing_ready']
        text = '\n'.join(page.extract_text() for page in PdfReader(BytesIO(z.read('user-calculation.pdf'))).pages)
        assert all(r['event_id'] in text for r in s['result']['sales'])


def load_tests(loader, tests, pattern):
    tests.addTest(FunctionTestCase(test_synthetic_partial_snapshot_multisale_status_and_rows))
    for count in (0, 1, 14, 50):
        check = partial(check_source_row_count_not_classification_filter_controls_structure, count)
        check.__name__ = f'test_source_row_count_controls_structure_{count}'
        tests.addTest(FunctionTestCase(check))
    return tests
