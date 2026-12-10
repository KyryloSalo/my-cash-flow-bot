"""Frozen policies. Additional v7 rules remain disabled pending primary statutes."""
from copy import deepcopy
import hashlib
import json
from pathlib import Path

EVIDENCE_PATH = "admin_service/investments/assets/policy_evidence.json"
EVIDENCE_SHA256 = "0489fc6f9774f54850443e96a42a6cce644dbf0d44e79f48fd3c35c5f51144fa"
body = (Path(__file__).parent / "assets" / "policy_evidence.json").read_bytes()
if hashlib.sha256(body).hexdigest() != EVIDENCE_SHA256:
    raise RuntimeError("Investment policy evidence differs from its frozen version.")
evidence = json.loads(body)
ADDITIONAL_EVIDENCE_SHA256 = '2649c4f8d721970581c7365cf8d915937c1ac9c122b8c9fede8117f1af9461a7'
additional_body = (Path(__file__).parent / 'assets' / 'master_policy_source_facts.json').read_bytes()
if hashlib.sha256(additional_body).hexdigest() != ADDITIONAL_EVIDENCE_SHA256:
    raise RuntimeError('Additional policy source facts differ from their frozen version.')
ADDITIONAL_EVIDENCE = json.loads(additional_body)
SOURCES = [
    {**row, "retrieved": evidence["retrieved_at"], "sha256": EVIDENCE_SHA256,
     "evidence_path": EVIDENCE_PATH, "checksum_representation": "curated_notes_json_not_original_bytes",
     "original_bytes_sha256": None, "local_http_status": 403, "evidence": "; ".join(row["supports"])}
    for row in evidence["sources"]
]
LOT_METHOD = {"status": "accounting_choice_not_statutory", "default": "explicit_broker_allocations", "fallback": "FIFO_accounting_only"}
CREDIT_RULES = {"allowed_tax": "pit", "military_levy": False,
                "limit": "lesser_of_documented_foreign_tax_and_ukrainian_pit_on_same_income",
                "requires": ["applicable_treaty", "proof_of_tax_paid", "income_linkage"]}
COMMON = {
    "supported_assets": ["stock", "etf"],
    "supported_tax_classifications": ["ordinary-stock", "ordinary_stock", "ordinary-etf", "ordinary_etf"],
    "needs_review_classifications": ["etf-unreviewed", "needs_review", "special_distribution", "derivative", "token", "unknown"],
    "pit_rate": "0.18", "levy_rate": "0.05", "dividend_pit_rate": "0.09",
    "allow_direct_fees": False, "fee_tax_review_required": True,
    "carry_loss_pit": True, "carry_loss_levy": False, "carry_loss_levy_review_required": False,
    "tax_lot_scope": "account_instrument_currency", "tax_lot_method": LOT_METHOD, "lot_method": LOT_METHOD,
    "template_status": "verified", "foreign_credit": "documented_per_income", "foreign_credit_rules": CREDIT_RULES,
    "foreign_credit_applies_to": ["pit"], "military_levy_foreign_credit": False,
    "exempt_sales_threshold_basis": "gross_sales_uah", "threshold_basis": "gross_annual_sales",
    "loss_rules": {"documented_losses_offset_same_tax_base": True, "levy_loss_offset": "not_applied_to_current_year_levy_base", "carry_forward": True},
    "carryforward": {"investment_result": True, "military_levy": False, "dividends": False},
    "fees": {"status": "documented_costs_only", "nonresident_broker_commissions": "not_auto_deducted_pending_case_specific_eligibility",
             "financial_cost": "kept_separately_from_tax_cost", "evidence_limit": "retained_primary_source_requires_documented_costs_but_does_not_blanket_approve_fees"},
    "deadlines": {"annual_return": "before 1 May of the following year under the general rule",
                  "payment": "before 1 August of the following year under the general rule",
                  "status": "verify_calendar_and_individual_extensions"},
    "form_mapping": {"main": "F0100215", "f1": "F0121215", "f1_section": "investment_assets"},
    "review_before_filing": True, "sources": SOURCES,
    "rule_sources": {"investment_rates": ["DPS-2025-SALES"], "dividend_rates": ["DPS-DIVIDENDS"],
                     "foreign_broker_fees": ["DPS-FOREIGN-DOCUMENTS"], "foreign_credit": ["DPS-FOREIGN-CREDIT"],
                     "loss_carry": ["DPS-LOSS-CARRY"], "historical_fx": ["DPS-HISTORICAL-FX"]},
}
POLICIES = {
    2025: {**COMMON, "id": "ua-investments-2025-v6", "year": 2025,
           "status": "verified_supported_scope", "verified": True,
           "exempt_sales_threshold": "4240", "sales_threshold_uah": "4240", "threshold_source": "DPS-2025-SALES",
           "unresolved": ["tax-pool boundaries and explicit allocations", "country-specific foreign-credit evidence", "official binary forms unavailable"]},
    2026: {**COMMON, "id": "ua-investments-2026-preliminary-v7", "year": 2026,
           "status": "preliminary_supported_scope", "verified": False,
           "additional_policy_evidence": {"path": "admin_service/investments/assets/master_policy_source_facts.json",
                                          "sha256": ADDITIONAL_EVIDENCE_SHA256,
                                          "facts": ADDITIONAL_EVIDENCE},
           "foreign_interest_policy": {"status": "blocked_primary_statute_verification",
                                       "rule_id": "ua-foreign-interest-2026-candidate-v1", "main_line": "10.10",
                                       "pit_rate": None, "levy_rate": None,
                                       "verification_targets_only": ["167.1", "170.11", "164.4", "XX.10.16-1"]},
           "ovdp_exemption_policy": {"status": "blocked_primary_statute_verification",
                                     "rule_id": "ua-ovdp-sale-2026-candidate-v1", "operations": ["sell"],
                                     "pit_exempt": None, "levy_exempt": None,
                                     "verification_targets_only": ["165.1.2", "165.1.52", "170.2.8", "XX.10.16-1"]},
           "exempt_sales_threshold": "4660", "sales_threshold_uah": "4660", "threshold_source": "DPS-2026-SALES",
           "unresolved": ["year not complete", "recheck rates, thresholds, deadlines and forms before filing",
                          "military-levy carryforward controls", "fee eligibility", "official binary forms unavailable"]},
}


def policy_for_year(year):
    if type(year) is not int or year not in POLICIES:
        raise ValueError(f"No Ukrainian investment policy is defined for {year!r}")
    return deepcopy(POLICIES[year])
