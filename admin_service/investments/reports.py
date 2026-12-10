"""Stable report-package adapter for investment views and export endpoints."""
import json
import hashlib
from io import BytesIO
from zipfile import ZIP_DEFLATED, ZipFile

from .documents import build_documents, write_member
from .money import wire
from .policies import get_policy


def generate_package(replay_result, *, year: int, profile: dict,
                     instruments: list | dict, metadata: dict | None = None,
                     policy_snapshot: dict | None = None, inputs_snapshot_bytes: bytes | None = None) -> bytes:
    """Return ZIP bytes with main.pdf, f1.pdf, calculations.pdf, metadata.json.

    PDFs are project outputs. ``metadata.json`` preserves policy provenance,
    mapping status, supplied instruments, and caller metadata. It explicitly
    prevents regenerated tables from being mistaken for official validated forms.
    """
    policy = get_policy(year) if policy_snapshot is None else json.loads(json.dumps(wire(policy_snapshot)))
    if not isinstance(profile, dict):
        raise ValueError("missing_profile")
    profile_payload = dict(profile)
    profile_payload["year"] = year
    caller_metadata = metadata or {}
    result_payload = dict(replay_result)
    instrument_rows = list(instruments.values()) if isinstance(instruments, dict) else instruments
    # The policy/evidence layer owns this confirmation.  Carry only an explicit
    # True value into the document builder; absent/false remains project-only.
    if caller_metadata.get("ordinary_classification_confirmed") is True:
        result_payload["ordinary_classification_confirmed"] = True
    snapshot = wire({"schema": "vydno.investment-report-snapshot.v1", "year": year,
                     "profile": profile_payload, "result": result_payload,
                     "instruments": instruments, "metadata": caller_metadata, "policy": policy})
    snapshot_bytes = json.dumps(snapshot, ensure_ascii=False, sort_keys=True,
                                separators=(",", ":"), allow_nan=False).encode("utf-8")
    frozen = json.loads(snapshot_bytes)
    pdf_zip = build_documents({**frozen["result"], "metadata": frozen["metadata"], "instrument_metadata": {str(row["id"]): row for row in instrument_rows}}, frozen["profile"])
    from .declaration_validation import declaration_fields, validate_declaration
    confirmations = caller_metadata.get('declaration_evidence', {})
    if not isinstance(confirmations, dict):
        raise ValueError('invalid_declaration_evidence')
    evaluation_date = caller_metadata.get('evaluation_date')
    declaration_result = {**frozen['result'], 'year': year}
    manifest = {
        'declaration_fields': declaration_fields(declaration_result, confirmations),
        'declaration_validation': validate_declaration(declaration_result, frozen['profile'], confirmations,
                                                       today=evaluation_date),
        "year": year,
        "policy_id": policy["id"],
        "policy_status": policy["status"],
        "official_form_status": policy["template_status"],
        "official_validated": False,
        "mapping_verified": False,
        "filing_ready": False,
        "project_only": True,
        "mapping_status": "official_registry_mapped_project_pdf",
        "form_ids": policy["form_mapping"],
        "provenance": policy["sources"],
        "unresolved": policy["unresolved"],
        "profile": frozen["profile"],
        "instruments": frozen["instruments"],
        "caller_metadata": frozen["metadata"],
        "policy_snapshot": frozen["policy"],
        "source_snapshot": "snapshot.json",
        "source_snapshot_sha256": hashlib.sha256(snapshot_bytes).hexdigest(),
    }
    output = BytesIO()
    with ZipFile(BytesIO(pdf_zip)) as source, ZipFile(output, "w", ZIP_DEFLATED) as dest:
        files = {name: source.read(name) for name in source.namelist()}
        files["snapshot.json"] = snapshot_bytes
        if inputs_snapshot_bytes is not None:
            if not isinstance(inputs_snapshot_bytes, bytes) or not isinstance(json.loads(inputs_snapshot_bytes), dict):
                raise ValueError("invalid_inputs_snapshot")
            files["inputs.json"] = inputs_snapshot_bytes
            manifest["inputs_snapshot"] = "inputs.json"
        manifest["files"] = {name: {"sha256": hashlib.sha256(content).hexdigest(), "bytes": len(content)}
                             for name, content in sorted(files.items())}
        for name, content in sorted(files.items()):
            write_member(dest, name, content)
        write_member(dest, "metadata.json", json.dumps(manifest, ensure_ascii=False,
                                                      indent=2, sort_keys=True, allow_nan=False))
    return output.getvalue()
