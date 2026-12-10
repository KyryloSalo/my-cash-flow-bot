from io import BytesIO
from unittest import FunctionTestCase, TestCase
from zipfile import ZipFile
import json
from pypdf import PdfReader
from investments.documents import build_documents, map_filled_values, official_asset_manifest


def test_builds_actually_filled_official_main_and_f1_for_ordinary_2025():
    result = {"sales_result": "300.00", "f1_gross": "1000.00", "f1_cost": "700.00",
              "carry_loss_input": "0", "taxable_base": "300.00", "levy_base": "300.00",
              "pit": "54.00", "levy": "15.00", "ordinary_classification_confirmed": True}
    payload = build_documents(result, {"year": 2025, "name": "Тест платник", "tax_id": "0000000000"})
    with ZipFile(BytesIO(payload)) as z:
        assert {"official-main-2025.pdf", "official-f1-2025.pdf", "official_acceptance.json"} <= set(z.namelist())
        acceptance = json.loads(z.read("official_acceptance.json"))
        assert acceptance["filled_official_output"] is True
        assert acceptance["year_applicability_verified"] is True
        for name, needles in (("official-main-2025.pdf", ["0000000000", "2025", "300.00"]),
                              ("official-f1-2025.pdf", ["0000000000", "2025", "1000.00", "700.00", "300.00"])):
            text = "\\n".join(page.extract_text() or "" for page in PdfReader(BytesIO(z.read(name))).pages)
            for needle in needles:
                assert needle in text


def test_official_binary_manifest_and_exact_2025_mapping():
    manifest = official_asset_manifest()
    assert manifest["reporting_year"] == 2025
    assert manifest["document_edition_year"] == 2026
    assert manifest["verified_binary"] is True
    mapped = map_filled_values({"sales_result": "300.00", "pit_due": "54.00", "levy_due": "45.00", "total_due": "99.00", "f1_gross": "1000.00", "f1_cost": "700.00", "carry_loss_input": "0", "taxable_base": "300.00", "levy_base": "300.00"}, {"year": 2025, "name": "Тест", "tax_id": "123"})
    assert mapped["HZY"] == 2025
    assert mapped["R0108G3"] == "300.00"
    assert mapped["R001G4"] == "1000.00"
    assert mapped["R001G5"] == "700.00"
    assert mapped["R001G6"] == "300.00"
    assert mapped["R031G6"] == "300.00"
    assert manifest["filled_official_output"] is False


def test_missing_profile_status():
    with TestCase().assertRaisesRegex(ValueError, "missing_profile"):
        build_documents({}, {})


def test_builds_three_readable_project_pdfs_with_long_history():
    result = {"total_due": "123.45", "f1_gross": "1000", "f1_cost": "700", "warnings": []}
    payload = build_documents(result, {"year": 2025, "name": "Тест платник", "tax_id": "0000000000"})
    with ZipFile(BytesIO(payload)) as z:
        assert {"main.pdf", "f1.pdf", "calculations.pdf", "README.txt"} <= set(z.namelist())
        for name in ("main.pdf", "f1.pdf", "calculations.pdf"):
            text = "\n".join(page.extract_text() or "" for page in PdfReader(BytesIO(z.read(name))).pages)
            assert "ПРОЄКТ" in text
            assert "Не є офіційним" in text
            assert "2025" in text


def test_compatibility_policy_and_report_package():
    import json
    from investments.policies import get_policy
    from investments.reports import generate_package
    assert get_policy(2025)["id"] == "ua-investments-2025-v6"
    payload = generate_package({"total_due": "0", "warnings": []}, year=2025,
                               profile={"name": "Тест", "tax_id": "1"},
                               instruments=[{"id": "ABC"}], metadata={"source": "test"})
    with ZipFile(BytesIO(payload)) as z:
        assert "metadata.json" in z.namelist()
        manifest = json.loads(z.read("metadata.json"))
        assert manifest["official_validated"] is False
        assert manifest["mapping_status"] == "official_registry_mapped_project_pdf"
        assert manifest["project_only"] is True
        assert manifest["form_ids"]["f1"] == "F0121215"
        assert manifest["profile"]["tax_id"] == "1"


def test_calculations_pdf_contains_transaction_detail_and_warnings():
    result = {
        "total_due": "123.45",
        "net_investment_result": "300",
        "transactions": [{"instrument": "ACME", "proceeds": "1000", "cost": "700"}],
        "warnings": ["missing broker statement"],
    }
    payload = build_documents(result, {"year": 2026, "name": "Платник", "tax_id": "123"})
    with ZipFile(BytesIO(payload)) as z:
        text = "\n".join(page.extract_text() or "" for page in PdfReader(BytesIO(z.read("calculations.pdf"))).pages)
        assert "Деталізація операцій" in text
        assert "ACME" in text
        assert "missing broker statement" in text


def test_provenance_does_not_fabricate_binary_checksums_and_pdf_has_filled_values():
    import json
    result = {"total_due": "123.45", "f1_gross": "1000", "f1_cost": "700", "sales_result": "300"}
    payload = build_documents(result, {"year": 2026, "name": "Платник", "tax_id": "123"})
    with ZipFile(BytesIO(payload)) as z:
        provenance = json.loads(z.read("form_provenance.json"))
        assert provenance["official_validated"] is False
        assert provenance["source_checksums"]["archive"] == "ff972b8edb9286528ee0439f9d97fe1f52063073ac0662c8f5cfe52b3ee42659"
        assert provenance["official_original_members"][0]["form_id"] == "F0100215"
        assert provenance["mapping_verified"] is False
        text = "\n".join(page.extract_text() or "" for page in PdfReader(BytesIO(z.read("f1.pdf"))).pages)
        assert "1000" in text and "700" in text and "300" in text
        assert "2026" in text and "ПРОЄКТ" in text


def load_tests(loader, tests, pattern):
    for test in (
        test_builds_actually_filled_official_main_and_f1_for_ordinary_2025,
        test_official_binary_manifest_and_exact_2025_mapping,
        test_missing_profile_status,
        test_builds_three_readable_project_pdfs_with_long_history,
        test_compatibility_policy_and_report_package,
        test_calculations_pdf_contains_transaction_detail_and_warnings,
        test_provenance_does_not_fabricate_binary_checksums_and_pdf_has_filled_values,
    ):
        tests.addTest(FunctionTestCase(test))
    return tests
