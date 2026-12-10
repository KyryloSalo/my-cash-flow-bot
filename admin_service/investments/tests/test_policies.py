from unittest import FunctionTestCase

from investments.policies import get_policy, policy_for_year


def test_2025_is_verified_only_for_supported_rules_with_evidence():
    p = policy_for_year(2025)
    assert p["status"] == "verified_supported_scope"
    assert p["verified"] is True
    assert p["pit_rate"] == "0.18"
    assert p["levy_rate"] == "0.05"
    assert p["dividend_pit_rate"] == "0.09"
    assert p["sales_threshold_uah"] == "4240"
    assert p["threshold_basis"] == "gross_annual_sales"
    assert p["carryforward"]["investment_result"] is True
    # Keep this metadata contract aligned with the existing projection test:
    # the documented prior loss reduces PIT, not the current levy base.
    assert p["carryforward"]["military_levy"] is False
    assert p["carry_loss_levy"] is False
    assert p["carry_loss_levy_review_required"] is False
    assert p["loss_rules"]["levy_loss_offset"] == "not_applied_to_current_year_levy_base"
    assert p["foreign_credit"] == "documented_per_income"
    assert p["foreign_credit_rules"]["allowed_tax"] == "pit"
    assert p["foreign_credit_rules"]["military_levy"] is False
    assert p["lot_method"]["status"] == "accounting_choice_not_statutory"
    assert p["form_mapping"]["main"] == "F0100215"
    assert p["form_mapping"]["f1"] == "F0121215"
    assert all(s["retrieved"] and s["sha256"] for s in p["sources"])
    assert all(s["supports"] and s["checksum_representation"] == "curated_notes_json_not_original_bytes" for s in p["sources"])
    assert all(s["original_bytes_sha256"] is None for s in p["sources"])


def test_2026_is_preliminary_and_does_not_claim_verified_rules():
    p = policy_for_year(2026)
    assert p["status"] == "preliminary_supported_scope"
    assert p["verified"] is False
    assert p["review_before_filing"] is True
    assert p["unresolved"]


def test_policy_is_deep_copied():
    first = get_policy(2025)
    first["sources"].append({"id": "MUTATION"})
    first["form_mapping"]["main"] = "BAD"
    second = get_policy(2025)
    assert second["form_mapping"]["main"] == "F0100215"
    assert all(row["id"] != "MUTATION" for row in second["sources"])


def test_unknown_year_is_rejected():
    try:
        policy_for_year(2024)
    except ValueError as exc:
        assert "No Ukrainian investment policy" in str(exc)
    else:
        raise AssertionError("unknown year must be rejected")


def load_tests(loader, tests, pattern):
    for test in (
        test_2025_is_verified_only_for_supported_rules_with_evidence,
        test_2026_is_preliminary_and_does_not_claim_verified_rules,
        test_policy_is_deep_copied,
        test_unknown_year_is_rejected,
    ):
        tests.addTest(FunctionTestCase(test))
    return tests
