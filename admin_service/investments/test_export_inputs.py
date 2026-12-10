"""Explicit, local-only synthetic assumptions for a report snapshot, never ledger writes."""
from copy import deepcopy
from .engine import replay
from .money import DomainError, wire
from .rates import fetch_rate, PendingRate


def supported_stock_calculation(data, year, policy, *, today):
    """Separate supported share figures; never relabel USDT swaps as fiat/stock."""
    from .tax import annual_tax
    instruments = data.get('instruments', [])
    crypto_ids = {str(i['id']) for i in instruments if i.get('asset_type') == 'crypto'}
    disposals = [e for e in data.get('events', []) if e.get('kind') == 'sell' and str(e.get('instrument_id')) in crypto_ids]
    if not data.get('synthetic_test_assumptions') or not disposals:
        return None
    events = [e for e in data['events'] if str(e.get('instrument_id')) not in crypto_ids]
    modes = {str(a['id']): 'partial' if a['cash_mode'] == 'incomplete' else a['cash_mode'] for a in data['accounts']}
    result = wire(annual_tax(replay(events, data.get('rates', {}), cash_modes=modes), year, policy,
                            history_confirmed=True, today=today, instruments=instruments))
    result['scope'] = 'ordinary_stock_and_dividends_only_crypto_excluded_not_zero'
    result['excluded_crypto_disposals'] = disposals
    return result


def synthetic_report_inputs(data, payload, *, enabled=False, rate_fetcher=fetch_rate):
    if payload.get('synthetic_test_assumptions') is not True:
        return data
    profile = payload.get('profile') or {}
    rows = data.get('events', [])
    if (not enabled or not rows or any(r.get('synthetic_demo') is not True for r in rows)
            or profile.get('tax_id') != '0000000000' or payload.get('history_confirmed') is not True):
        raise DomainError('synthetic_test_only', 'Explicit test assumptions require local DEBUG, an entirely synthetic ledger, test identity 0000000000 and confirmed synthetic history.')
    result = deepcopy(data)
    result["original_input_before_assumptions"] = deepcopy(data)
    rates = result.setdefault('rates', {})
    failures = []
    for row in result['events']:
        currency, day = row.get('currency'), row.get('trade_date')
        # NBU has no USDT quotation. Crypto purchases stay unmapped to stock F1;
        # any taxable crypto event is blocked by the normal tax kernel.
        key = f'{day}|{currency}'
        if currency in {'USD', 'EUR', 'GBP', 'UAH'} and key not in rates:
            try:
                rates[key] = rate_fetcher(currency, day)
            except PendingRate:
                failures.append({'currency': currency, 'requested_date': day, 'status': 'pending'})
        if row.get('kind') in {'dividend', 'dividend_correction'}:
            row['source_country'] = 'US'
    for instrument in result['instruments']:
        if instrument.get('asset_type') == 'stock':
            instrument['tax_classification'] = 'ordinary_stock'
            instrument['domicile'] = 'US'
            instrument['classification_provenance'] = 'explicit_synthetic_test_assumption_not_verified_security'
    modes = {str(a['id']): 'partial' if a['cash_mode'] == 'incomplete' else a['cash_mode'] for a in result['accounts']}
    result['replay'] = wire(replay(result['events'], rates, cash_modes=modes))
    for key in ('positions', 'cash', 'warnings'):
        if key in result['replay']:
            result[key] = deepcopy(result['replay'][key])
    result['working_state_provenance'] = 'recomputed_after_explicit_synthetic_assumptions; original input retained separately'
    result['synthetic_test_assumptions'] = {
        'scope': 'report_snapshot_only_no_ledger_mutation',
        'no_other_income_deductions_credits': True,
        'whole_person_scenario': 'SYNTHETIC ONLY: no other taxable/exempt incomes, deductions, credits, business/agricultural liabilities or social contributions; not a real-person assertion',
        'history': 'synthetic scenario starts in 2026; no pre-scenario losses',
        'classification': 'synthetic stock rows represent ordinary shares, not ticker-based legal verification',
        'dividends': 'synthetic US ordinary foreign dividends; no foreign tax credit claimed',
        'crypto': 'Crypto-to-USDT disposals remain separate and unresolved, never stock F1 or assumed USDT=USD; see excluded_crypto_disposals and source ledger',
        'fx': 'dated NBU rates, never current market quotes or USDT=USD',
        'pending_rates': failures,
        'filing_ready': False,
    }
    return result
