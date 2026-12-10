"""Bounded declaration evidence; confirmations never constitute legal approval."""
from decimal import Decimal, InvalidOperation
from .money import DomainError

BOOLEAN_KEYS = ('all_accounts_confirmed','source_documents_confirmed','income_types_confirmed',
                'prior_loss_confirmed','domestic_withholding_confirmed','foreign_credit_confirmed',
                'other_income_confirmed','no_other_income','tax_authority_confirmed')
AMOUNT_KEYS = ('domestic_pit','domestic_levy','prior_loss')
PROFILE_KEYS = ('name','full_name','tax_id','address','tax_address','tax_office','tax_authority',
                'postal_code','region','district','city','street','building','building_block','apartment',
                'phone','email','signer_name','representative_name','representative_tax_id',
                'tax_residence','residency','declaration_type','report_type','filing_by','filling_by','taxpayer_category')

def declaration_inputs(payload):
    raw = payload.get('profile', {})
    evidence = payload.get('declaration_evidence', {})
    if not isinstance(raw, dict) or not isinstance(evidence, dict):
        raise DomainError('invalid_declaration_evidence','Expected profile and evidence objects.')
    profile = {}
    for key in PROFILE_KEYS:
        if key in raw:
            if not isinstance(raw[key], str) or len(raw[key]) > 500:
                raise DomainError('invalid_profile','Expected bounded text.',field=key)
            profile[key] = raw[key].strip()
    for canonical, alias in [('full_name','name'),('tax_address','address'),('tax_authority','tax_office'),
                             ('tax_residence','residency'),('declaration_type','report_type'),('filing_by','filling_by')]:
        value=profile.get(canonical,profile.get(alias,''))
        profile[canonical]=profile[alias]=value
    confirmation=raw.get('residence_confirmed',raw.get('tax_residence_confirmed',False))
    if type(confirmation) is not bool:
        raise DomainError('invalid_profile','Residency confirmation must be boolean.')
    profile.update(residence_confirmed=confirmation,tax_residence_confirmed=confirmation,
                   residence_year=payload.get('year'))
    clean={}
    for key in BOOLEAN_KEYS:
        if key in evidence:
            if type(evidence[key]) is not bool:
                raise DomainError('invalid_declaration_evidence','Confirmation must be boolean.',field=key)
            clean[key]=evidence[key]
    for key in AMOUNT_KEYS:
        if key not in evidence or evidence[key] in (None,''):
            continue
        value=evidence[key]
        try:
            if isinstance(value,bool) or not isinstance(value,(str,int,float)):
                raise ValueError()
            text = str(value)
            # Bound parsing first, then fixed-point expansion (including signed
            # zero). Scientific notation is allowed within 24 coefficient digits
            # and exponent/scale +/-24; never round monetary input via float.
            if len(text) > 64:
                raise ValueError()
            coefficient = text.lower().split('e', 1)[0]
            if sum(char.isdecimal() for char in coefficient) > 24:
                raise ValueError()
            amount=Decimal(text)
            if not amount.is_finite():
                raise ValueError()
            if not -24 <= amount.as_tuple().exponent <= 24:
                raise ValueError()
            if amount < 0 or amount > Decimal('999999999999999'):
                raise ValueError()
        except (InvalidOperation,ValueError):
            raise DomainError('invalid_declaration_evidence','Enter a finite nonnegative amount.',field=key)
        clean[key]=format(amount,'f')
    return profile,clean
