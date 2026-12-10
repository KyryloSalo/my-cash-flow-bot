"""Fail-closed declaration readiness. Evidence is not inferred from citizenship or zeros.

This release deliberately has no authorized production policy-approval adapter.
A caller-supplied boolean is NOT a tax adviser's signature or form verification.
"""
from .money import iso_date, decimal_value, money_round, ZERO


def declaration_fields(result, evidence):
    """Canonical F1 -> main transfers; unknown confirmations stay null.

    Other income is not fabricated: aggregate fields are provisional unless
    the caller explicitly confirms the full-person scope.
    """
    from decimal import Decimal
    def amount(key):
        value = result.get(key)
        return None if value is None else Decimal(str(value))
    def text(value):
        return None if value is None else format(money_round(value), '.2f')
    def add(*values):
        return None if any(v is None for v in values) else sum(values, ZERO)
    confirmed = evidence.get('domestic_withholding_confirmed') is True
    domestic_pit = decimal_value(evidence['domestic_pit'], 'domestic_pit') if confirmed and evidence.get('domestic_pit') is not None else None
    domestic_levy = decimal_value(evidence['domestic_levy'], 'domestic_levy') if confirmed and evidence.get('domestic_levy') is not None else None
    pit, levy, base = amount('pit'), amount('levy'), amount('taxable_base')
    due_pit = None if pit is None or domestic_pit is None else max(pit-domestic_pit, ZERO)
    due_levy = None if levy is None or domestic_levy is None else max(levy-domestic_levy, ZERO)
    prior = amount('carry_loss_input') if evidence.get('prior_loss_confirmed') is True else None
    net = amount('sales_result')
    adjusted = None if net is None or prior is None else net-prior
    f1 = dict(zip(('R001G4','R001G5','R001G6','R002G6','R003G6','R031G6','R032G6',
                   'R004G6','R041G6','R042G6','R005G6','R051G6','R052G6'),
                  map(text, (amount('f1_gross'),amount('f1_cost'),net,prior,adjusted,
                             base, None if adjusted is None else max(-adjusted,ZERO),
                             pit,domestic_pit,due_pit,levy,domestic_levy,due_levy))))
    if 'foreign_income_main' in result:
        foreign = result['foreign_income_main'] or {}
        def foreign_amount(key):
            value = foreign.get(key)
            return None if value is None else Decimal(str(value))
        gross, div_pit, div_levy = map(foreign_amount, ('gross_uah', 'pit', 'levy'))
    else:
        gross, div_pit, div_levy = amount('dividend_gross'), amount('dividend_pit'), amount('dividend_levy')
    main = {'R0108G3':text(base), 'R0108G4':text(domestic_pit), 'R0108G5':text(domestic_levy),
            'R0108G6':text(due_pit), 'R0108G7':text(due_levy),
            'R01010G3':text(gross), 'R01010G6':text(div_pit), 'R01010G7':text(div_levy)}
    complete_scope = evidence.get('other_income_confirmed') is True and evidence.get('no_other_income') is True
    total_income = add(base,gross) if complete_scope else None
    total_pit = add(due_pit,div_pit) if complete_scope else None
    total_levy = add(due_levy,div_levy) if complete_scope else None
    credit = amount('foreign_credit') if evidence.get('foreign_credit_confirmed') is True else None
    main.update({'R010G3':text(total_income),'R010G4':text(domestic_pit) if complete_scope else None,
                 'R010G5':text(domestic_levy) if complete_scope else None,
                 'R010G6':text(total_pit),'R010G7':text(total_levy),
                 'R012G3':text(total_income),'R013G3':text(total_pit),'R018G3':text(credit),
                 'R0201G3':text(None if total_pit is None or credit is None else max(total_pit-credit,ZERO)),
                 'R0211G3':text(total_levy)})
    return {'f1': f1, 'main': main, 'attach_f1': bool(result.get('sales')),
            'complete_person_scope': complete_scope, 'filing_ready': False,
            'rounding': 'round_each_income_and_cost_column_half_up_then_subtract_and_sum'}



def validate_declaration(result, profile, evidence, *, today=None):
    year = result.get('year', profile.get('year'))
    blockers = []
    def require(condition, code):
        if not condition:
            blockers.append(code)
    require(type(year) is int and today is not None and iso_date(today, 'today').year > year,
            'unfinished_year')
    require(profile.get('tax_residence') == 'UA' and profile.get('residence_year') == year
            and profile.get('residence_confirmed') is True, 'residence_unconfirmed')
    for key, code in [('all_accounts_confirmed','accounts_unconfirmed'),
                      ('other_income_confirmed','other_income_unconfirmed'),
                      ('prior_loss_confirmed','prior_loss_unconfirmed'),
                      ('domestic_withholding_confirmed','domestic_withholding_unconfirmed'),
                      ('foreign_credit_confirmed','foreign_credit_unconfirmed'),
                      ('source_documents_confirmed','source_documents_unconfirmed')]:
        require(evidence.get(key) is True, code)
    identifier = str(profile.get('tax_id', ''))
    # Full identity verification is external; format alone never makes an ID real.
    require(len(identifier) == 10 and identifier.isascii() and identifier.isdigit()
            and len(set(identifier)) > 1 and evidence.get('identity_verified') is True,
            'identity_unverified')
    require(profile.get('full_name') and profile.get('tax_address')
            and profile.get('tax_authority') and evidence.get('tax_authority_confirmed') is True,
            'profile_incomplete')
    require(profile.get('declaration_type') in ('reporting','new_reporting','amending'),
            'declaration_type_missing')
    require(profile.get('filing_by') in ('self','representative') and profile.get('taxpayer_category'),
            'taxpayer_category_missing')
    for warning in result.get('warnings', []):
        if warning.get('blocking'):
            blockers.append(warning.get('code', 'calculation_incomplete'))
    # Never let synthetic metadata, a claimed verified policy, or a closed year
    # bypass absent independent legal approval and official-form verification.
    blockers.extend(['legal_approval_missing', 'current_form_verification_missing'])
    return {'mode': 'preview', 'filing_ready': False,
            'label': 'Попередній розрахунок, НЕ для подання',
            'as_of': today, 'year': year, 'blockers': list(dict.fromkeys(blockers)),
            'external_approval_required': True, 'electronic_submission_supported': False}
