"""Pure annual projection under an explicitly supplied versioned policy.

There is deliberately no built-in/current Ukrainian tax policy here. Accounting
FIFO, rate dates and direct-fee eligibility require separately reviewed legal
rules before a filing adapter can use them. ``complete`` means complete for the
supplied inputs/policy, never accepted by or ready for submission to the tax office.
"""
from collections.abc import Mapping
from decimal import Decimal, InvalidOperation, localcontext
import re

from .money import DomainError, ONE, PRECISION, ZERO, decimal_value, iso_date, money_round, optional_sum, wire


_RESULT_DECIMAL = re.compile(r"-?[0-9]+(?:\.[0-9]+)?\Z")
CALCULATION_VERSION = 'annual-tax-v2'


def _amount(value, field):
    """Read already computed high-precision replay values, without wire truncation."""
    if value is None:
        return None
    if not isinstance(value, (str, Decimal)):
        raise DomainError("invalid_replay", f"{field}: replay money must be a decimal string.")
    text = str(value)
    if len(text) > 160 or not _RESULT_DECIMAL.fullmatch(text):
        raise DomainError("invalid_replay", f"{field}: invalid replay money.")
    try:
        number = Decimal(text)
    except InvalidOperation as exc:
        raise DomainError("invalid_replay", f"{field}: invalid replay money.") from exc
    if not number.is_finite():
        raise DomainError("invalid_replay", f"{field}: money must be finite.")
    return number


def _difference(left, right):
    return None if left is None or right is None else left - right


def _rate(policy, key):
    value = decimal_value(policy.get(key), key)
    if value > ONE:
        raise DomainError("invalid_policy", f"{key}: a rate must be between zero and one.")
    return value


def _documented_ovdp(row, policy):
    """No ticker/prefix inference. Evidence references are not legal approval."""
    rule = policy.get('ovdp_exemption_policy', {})
    identity = row.get('instrument_identity', {})
    if not isinstance(identity, Mapping):
        return False
    return (rule.get('status') in {'source_verified', 'verified-test'}
            and rule.get('rule_id') and row.get('kind') in rule.get('operations', [])
            and rule.get('pit_exempt') is True and rule.get('levy_exempt') is True
            and row.get('asset_type') == 'bond' and row.get('tax_classification') == 'ua_ovdp'
            and identity.get('instrument_id') == row.get('instrument_id')
            and isinstance(identity.get('isin'), str)
            and re.fullmatch(r'[A-Z]{2}[A-Z0-9]{9}[0-9]', identity['isin'])
            and identity.get('issuer_country') == 'UA'
            and identity.get('issuer_type') == 'ministry_of_finance'
            and identity.get('security_type') == 'domestic_government_bond'
            and identity.get('review_status') == 'confirmed' and identity.get('document_id')
            and row.get('source_document_id') and row.get('gross_uah') is not None)


def annual_tax(result, year, policy, *, history_confirmed=False, today=None,
               carry_loss=None, carry_loss_confirmed=False, instruments=None):
    """Project supported sales/ordinary dividends; never invent missing basis/FX.

    ``today`` is explicit, keeping this kernel deterministic and free of clocks.
    Credit limits and certificate verification must be supplied by the policy/
    document service; a broker withholding alone never authorizes a credit.
    A filing-ready result additionally requires profile, legal/template review
    and the declaration wizard, which are not implemented by this function.
    """
    with localcontext() as context:
        context.prec = PRECISION
        if instruments is not None:
            if not isinstance(result, Mapping) or not isinstance(result.get("events"), Mapping):
                raise DomainError("invalid_replay", "A completed accounting replay is required.")
            if isinstance(instruments, Mapping):
                instruments = list(instruments.values())
            if not isinstance(instruments, list) or any(not isinstance(row, Mapping) or "id" not in row for row in instruments):
                raise DomainError("invalid_instruments", "Use authoritative instrument metadata.")
            metadata = {str(row["id"]): row for row in instruments}
            rows = {}
            for key, row in result["events"].items():
                item = metadata.get(str(row.get("instrument_id")), {})
                rows[key] = {**row, "asset_type": item.get("asset_type", "unknown"),
                             "tax_classification": item.get("tax_classification", "unknown"),
                             "instrument_identity": item.get("instrument_identity", {})}
            result = {**result, "events": rows}
        if not isinstance(result, Mapping) or not isinstance(result.get("events"), Mapping):
            raise DomainError("invalid_replay", "A completed accounting replay is required.")
        automatic = carry_loss is None
        loss_rows, loss_unknown = [], False
        if automatic:
            from .policy_definitions import policy_for_year
            carry_loss = "0"
            years = sorted({iso_date(row.get("trade_date"), "trade_date").year
                            for row in result["events"].values()
                            if row.get("kind") == "sell" and iso_date(row.get("trade_date"), "trade_date").year < year})
            for previous_year in years:
                try:
                    previous_policy = policy_for_year(previous_year)
                except ValueError:
                    loss_unknown = True
                    break
                prior = _annual_tax(result, previous_year, previous_policy, history_confirmed,
                                    today, carry_loss, history_confirmed)
                loss_rows.append({"year": previous_year, "sales_result": prior["sales_result"],
                                  "carry_loss_next": prior["carry_loss_next"], "policy_id": previous_policy["id"]})
                if prior["carry_loss_next"] is None or any(w.get("blocking") and w.get("code") not in
                        {"history_not_confirmed", "unverified_policy", "unverified_template", "unfinished_year"}
                        for w in prior["warnings"]):
                    loss_unknown = True
                    break
                carry_loss = prior["carry_loss_next"]
            carry_loss_confirmed = history_confirmed and not loss_unknown
        calculated = _annual_tax(result, year, policy, history_confirmed, today,
                                 carry_loss, carry_loss_confirmed)
        calculated["carry_loss_source"] = "confirmed_ledger" if automatic and history_confirmed else "entered_ledger" if automatic else "explicit_documented_input"
        calculated["carry_loss_years"] = loss_rows
        if automatic and (loss_unknown or not history_confirmed):
            calculated["warnings"].append({"code": "automatic_carry_loss_incomplete", "message": "Prior-year loss requires complete confirmed ledger history and dated FX; no missing amount is assumed to be zero.", "blocking": True})
            calculated.update(complete=False, status="preliminary")
            if loss_unknown or not history_confirmed:
                for field in ("carry_loss_input", "carry_loss_next", "taxable_base", "pit", "total_due"):
                    calculated[field] = None
                if policy["carry_loss_levy"]:
                    calculated["levy_base"] = calculated["levy"] = None
        return calculated


def _annual_tax(result, year, policy, history_confirmed, today, carry_loss, carry_loss_confirmed):
    if type(year) is not int or not 1900 <= year <= 9999:
        raise DomainError("invalid_year", "An explicit calendar tax year is required.")
    if not isinstance(policy, Mapping) or policy.get("year") != year or not policy.get("id"):
        raise DomainError("invalid_policy", "Select an explicit policy version for this tax year.")
    if not isinstance(result, Mapping) or not isinstance(result.get("events"), Mapping):
        raise DomainError("invalid_replay", "A completed accounting replay is required.")
    for flag in ("verified", "allow_direct_fees", "carry_loss_pit", "carry_loss_levy"):
        if type(policy.get(flag)) is not bool:
            raise DomainError("invalid_policy", f"{flag}: an explicit boolean policy decision is required.")
    pit_rate, levy_rate, dividend_rate = (_rate(policy, key) for key in
                                         ("pit_rate", "levy_rate", "dividend_pit_rate"))
    prior_loss = decimal_value(carry_loss, "carry_loss")
    threshold = decimal_value(policy.get("exempt_sales_threshold"), "exempt_sales_threshold")
    warnings = []

    def warn(code, message, *, event_id=None, blocking=True):
        warnings.append({"code": code, "message": message, "event_id": event_id, "blocking": blocking})

    if history_confirmed is not True:
        warn("history_not_confirmed", "Confirm all accounts and complete transaction history for this person.")
    if today is None:
        warn("evaluation_date_missing", "An explicit evaluation date is required before a final-year status.")
    elif iso_date(today, "today").year <= year:
        warn("unfinished_year", "This tax year has not ended; the result is preliminary.")
    if policy["verified"] is not True:
        warn("unverified_policy", "Critical legal assumptions in this policy have not been verified.")
    supported_scope = policy.get("tax_lot_scope") == "account_instrument_currency"
    if not supported_scope:
        warn("unsupported_tax_pool", "This kernel cannot implement the selected tax-lot pooling rule.")
    if policy.get("template_status") not in {"verified", "verified-test"}:
        warn("unverified_template", "The official form edition has not been verified for the selected year.")
    if carry_loss_confirmed is not True:
        warn("unconfirmed_carry_loss", "The prior-year loss, including an entered zero, has not been documented and confirmed.")
    if prior_loss and policy.get("carry_loss_levy_review_required"):
        pass

    through_year = {row["id"]: row for row in result["events"].values()
                    if iso_date(row.get("trade_date"), "trade_date").year <= year}
    selected = [row for row in through_year.values()
                if iso_date(row.get("trade_date"), "trade_date").year == year]
    relevant_ids = {row["id"] for row in selected if row["kind"] in {"sell", "interest", "dividend", "dividend_correction", "unsupported_corporate_action"}}
    review_ids = set()
    unsupported_income = False
    interest_policy = policy.get("foreign_interest_policy", {})
    supported_interest = set()
    ovdp_ids = {row['id'] for row in selected if row['kind'] == 'sell' and _documented_ovdp(row, policy)}
    unresolved_actions = [row for row in through_year.values() if row['kind'] == 'unsupported_corporate_action']
    # An unresolved action can affect lots transferred to another account. Until
    # that provenance is reconciled, do not publish a person-level tax total.
    unsupported_income = bool(unresolved_actions)
    for action in unresolved_actions:
        warn('unsupported_corporate_action', 'Corporate-action basis has not been validated; affected disposals cannot produce a tax total.', event_id=action['id'])
        review_ids.update(row['id'] for row in selected if row['kind'] == 'sell'
                          and row.get('account_id') == action.get('account_id')
                          and (not action.get('instrument_id') or row.get('instrument_id') == action.get('instrument_id'))
                          and row['trade_date'] >= action['trade_date'])
    for row in selected:
        if row['kind'] == 'interest':
            country, currency = row.get('source_country'), row.get('currency')
            if (row.get('income_class') == 'foreign_interest'
                    and isinstance(country, str) and re.fullmatch(r'[A-Z]{2}', country)
                    and country != 'UA' and isinstance(currency, str)
                    and re.fullmatch(r'[A-Z][A-Z0-9]{2,11}', currency)
                    and interest_policy.get('status') in {'source_verified', 'verified-test'}
                    and interest_policy.get('main_line') == '10.10'
                    and interest_policy.get('rule_id')):
                supported_interest.add(row['id'])
            else:
                warn('unsupported_income_type', 'Foreign interest requires an explicit income class, country, currency and source-verified year policy.', event_id=row['id'])
                unsupported_income = True
        if row['kind'] in {'cashback', 'stock_lending', 'other_income'}:
            warn('unsupported_income_type', 'Classify this income under a separately reviewed policy; dividend rates are not assumed.', event_id=row['id'])
            unsupported_income = True
        if row["kind"] == "sell":
            relevant_ids.update(piece["buy_id"] for piece in row.get("allocations", []))
        if row['id'] in ovdp_ids:
            continue
        if row.get("asset_type", "stock") not in {"stock", "etf"} and row["kind"] in {"sell", "dividend", "dividend_correction"}:
            warn("unsupported_tax_asset", "This asset is outside the ordinary long-stock/ETF policy.", event_id=row["id"])
            review_ids.add(row["id"])
        if row["kind"] in {"sell", "dividend", "dividend_correction"} and "tax_classification" in row and row["tax_classification"] not in policy.get("supported_tax_classifications", []):
            warn("instrument_tax_classification_needs_review", "Confirm the actual instrument or distribution tax classification; its ticker is not evidence.", event_id=row["id"])
            review_ids.add(row["id"])
        if row["kind"] == "sell" and policy.get("fee_tax_review_required") and (row.get("fees") or _amount(row.get("buy_fee_cost_uah"), "buy_fee_cost_uah") not in (None, ZERO)):
            warn("fee_excluded_from_tax_cost", "The supplied fee is retained in financial P/L but is not auto-applied to investment tax cost; eligibility requires documented, case-specific review.", event_id=row["id"], blocking=False)
    for warning in result.get("warnings", []):
        if warning.get("affects_tax") and (warning.get("event_id") in relevant_ids
                                          or (warning.get("code") == "unsupported_corporate_action"
                                              and warning.get("event_id") in through_year)):
            warn(warning["code"], warning["message"], event_id=warning.get("event_id"))

    sale_rows, dividend_rows, interest_rows, excluded_ovdp = [], [], [], []
    for row in selected:
        if row['id'] in ovdp_ids:
            excluded_ovdp.append({'event_id': row['id'], 'instrument_id': row['instrument_id'],
                                  'account_id': row['account_id'], 'gross_uah': _amount(row['gross_uah'], 'ovdp.gross_uah'),
                                  'exclusion_reason': 'documented_ua_ovdp',
                                  'source_document_id': row['source_document_id'],
                                  'instrument_identity': row['instrument_identity'],
                                  'rule_id': policy['ovdp_exemption_policy']['rule_id']})
            continue
        if row["kind"] == "sell":
            gross = _amount(row.get("gross_uah"), "sale.gross_uah")
            cost = _amount(row.get("cost_uah" if policy["allow_direct_fees"] else "principal_cost_uah"), "sale.cost_uah")
            fee = _amount(row.get("direct_fee_uah"), "sale.fee_uah") if policy["allow_direct_fees"] else ZERO
            total_cost = optional_sum([cost, fee])
            # Official monetary columns are fixed to kopecks BEFORE subtraction.
            # Totals sum those same visible columns, never hidden precision.
            raw_gross, raw_cost = gross, total_cost
            gross = None if gross is None else money_round(gross).normalize()
            total_cost = None if total_cost is None else money_round(total_cost).normalize()
            sale_rows.append({"event_id": row["id"], "instrument_id": row["instrument_id"],
                              "account_id": row["account_id"], "gross_uah": gross,
                              "raw_gross_uah": raw_gross, "raw_f1_cost": raw_cost,
                              "acquisition_cost_uah": cost, "sale_fee_uah": fee,
                              "f1_cost": total_cost, "result_uah": _difference(gross, total_cost),
                              "allocations": row.get("allocations", [])})
        elif row["kind"] in {"dividend", "dividend_correction"} or row['id'] in supported_interest:
            is_interest = row['id'] in supported_interest
            gross = _amount(row.get("gross_uah"), "dividend.gross_uah")
            withheld = _amount(row.get("withheld_uah"), "dividend.withheld_uah")
            income_rate = _rate(interest_policy, 'pit_rate') if is_interest else dividend_rate
            income_levy_rate = _rate(interest_policy, 'levy_rate') if is_interest else levy_rate
            dividend_pit = None if gross is None or row["id"] in review_ids else gross * income_rate
            dividend_levy = None if gross is None or row["id"] in review_ids else gross * income_levy_rate
            credit_status = row.get("credit_status", "not_claimed")
            credit = ZERO
            if credit_status not in {"not_claimed", "pending", "denied", "confirmed"}:
                raise DomainError("invalid_credit", "Choose an explicit foreign-credit document status.", event_id=row["id"])
            if credit_status == "pending":
                warn("pending_foreign_credit", "Foreign-tax documents are still under review.", event_id=row["id"])
            elif credit_status == "confirmed":
                if (policy.get("foreign_credit") != "documented_per_income" or not row.get("credit_document_id")
                        or row.get("credit_limit_uah") is None or not row.get("source_country")
                        or row.get("credit_country_eligible") is not True):
                    warn("unconfirmed_foreign_credit", "A reviewed per-income limit and document are required for credit.",
                         event_id=row["id"])
                else:
                    limit = decimal_value(row["credit_limit_uah"], "credit_limit_uah")
                    credit = None if withheld is None or dividend_pit is None else min(withheld, dividend_pit, limit)
            destination = interest_rows if is_interest else dividend_rows
            destination.append({"event_id": row["id"], "source_country": row.get("source_country"),
                                  "income_class": "foreign_interest" if is_interest else "foreign_dividend",
                                  "currency": row.get("currency"), "main_line": "10.10",
                                  "gross_uah": gross, "pit": dividend_pit, "levy": dividend_levy,
                                  "foreign_withheld": withheld, "foreign_credit": credit,
                                  "credit_status": credit_status, "credit_document_id": row.get("credit_document_id")})

    gross_sales = optional_sum(row["gross_uah"] for row in sale_rows)
    f1_cost = optional_sum(row["f1_cost"] for row in sale_rows)
    sales_result = _difference(gross_sales, f1_cost)
    if not supported_scope or any(row["event_id"] in review_ids for row in sale_rows):
        sales_result = None
    dividend_gross = optional_sum(row["gross_uah"] for row in dividend_rows)
    dividends_pit = optional_sum(row["pit"] for row in dividend_rows)
    dividends_levy = optional_sum(row["levy"] for row in dividend_rows)
    interest_gross = optional_sum(row['gross_uah'] for row in interest_rows)
    interest_pit = money_round(optional_sum(row['pit'] for row in interest_rows)) if all(row['pit'] is not None for row in interest_rows) else None
    interest_levy = money_round(optional_sum(row['levy'] for row in interest_rows)) if all(row['levy'] is not None for row in interest_rows) else None
    if any(row['kind'] == 'interest' and row['id'] not in supported_interest for row in selected):
        interest_gross = interest_pit = interest_levy = None
    foreign_withheld = optional_sum(row["foreign_withheld"] for row in dividend_rows + interest_rows)
    credit = optional_sum(row["foreign_credit"] for row in dividend_rows + interest_rows)
    base = levy_base = pit = levy = carry_next = None
    exempt = bool(history_confirmed is True and threshold and gross_sales is not None and gross_sales <= threshold and not review_ids)
    if sales_result is not None:
        effective = ZERO if exempt else sales_result
        base = max(effective - (prior_loss if policy["carry_loss_pit"] else ZERO), ZERO)
        levy_base = max(effective - (prior_loss if policy["carry_loss_levy"] else ZERO), ZERO)
        carry_next = max(prior_loss - max(effective, ZERO), ZERO) + max(-effective, ZERO)
        pit, levy = money_round(base * pit_rate), money_round(levy_base * levy_rate)
    div_pit = None if dividends_pit is None else money_round(dividends_pit)
    div_levy = None if dividends_levy is None else money_round(dividends_levy)
    foreign_pit = optional_sum([div_pit, interest_pit])
    allowed_credit = None if credit is None or foreign_pit is None else min(money_round(credit), foreign_pit)
    dividend_credit = optional_sum(row['foreign_credit'] for row in dividend_rows)
    div_pit_after_credit = _difference(div_pit, None if dividend_credit is None else money_round(dividend_credit))
    foreign_pit_after_credit = _difference(foreign_pit, allowed_credit)
    foreign_gross = optional_sum([dividend_gross, interest_gross])
    foreign_levy = optional_sum([div_levy, interest_levy])
    total = None if unsupported_income else optional_sum([pit, levy, foreign_pit_after_credit, foreign_levy])
    if total is None:
        warn("missing_calculation_inputs", "Missing rates, basis or a supported policy prevent a monetary total.")
    complete = total is not None and not any(warning["blocking"] for warning in warnings)
    excluded_sales = excluded_ovdp
    annual_sales_gross = optional_sum([gross_sales, optional_sum(row['gross_uah'] for row in excluded_ovdp)])
    if exempt:
        excluded_sales += [{**row, 'exclusion_reason': 'annual_170_2_8_threshold_under_supplied_policy'} for row in sale_rows]
        sale_rows = []
        gross_sales = f1_cost = sales_result = ZERO
    return wire({"year": year, "policy_id": policy["id"], "calculation_version": CALCULATION_VERSION,
                 "status": "complete_for_entered_data" if complete else "preliminary",
                 "complete": complete, "filing_ready": False, "history_confirmed": history_confirmed is True,
                 "account_ids": sorted({row["account_id"] for row in through_year.values()}),
                 "f1_gross": gross_sales, "f1_cost": f1_cost, "sales_result": sales_result,
                 "taxable_base": base, "levy_base": levy_base, "exempt_sales": exempt,
                 "carry_loss_input": prior_loss, "carry_loss_next": carry_next,
                 "pit": pit, "levy": levy, "dividend_gross": dividend_gross,
                 "dividend_pit": div_pit, "dividend_levy": div_levy,
                 "foreign_withheld": foreign_withheld, "foreign_credit": allowed_credit,
                 "dividend_pit_after_credit": div_pit_after_credit, "total_due": total,
                 "interest_gross": interest_gross, "interest_pit": interest_pit, "interest_levy": interest_levy,
                 "interest": interest_rows,
                 "foreign_income_main": {"line": "10.10", "gross_uah": foreign_gross,
                                         "pit": foreign_pit, "levy": foreign_levy,
                                         "rows": dividend_rows + interest_rows},
                 "total_due_status": "estimate_under_supplied_policy",
                 "annual_sales_gross": annual_sales_gross, "excluded_sales": excluded_sales,
                 "sales": sale_rows, "dividends": dividend_rows, "warnings": warnings})
