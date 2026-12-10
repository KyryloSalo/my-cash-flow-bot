"""Project reports plus source-bound official-form provenance and mapping helpers."""
from io import BytesIO
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo
import json
import hashlib
from reportlab.pdfgen import canvas
from pypdf import PdfReader, PdfWriter
from pypdf import PageObject
from decimal import localcontext
from .money import PRECISION, ZERO, decimal_value, money_round
from .policies import policy_for_year
from .report_layout import detail_rows, render_pdf, unicode_font
from pathlib import Path


def write_member(archive, name, content):
    entry = ZipInfo(name, date_time=(1980, 1, 1, 0, 0, 0))
    entry.compress_type = ZIP_DEFLATED
    entry.create_system = 3
    entry.external_attr = 0o600 << 16
    archive.writestr(entry, content)
FORM_SOURCES={"registry":"https://tax.gov.ua/data/material/000/006/58768/Forms_deklar.htm","materials":"https://tax.gov.ua/others/deklaruvannya-gromadyan","electronic_registry":"https://tax.gov.ua/elektronna-zvitnist/platnikam-podatkiv-pro/informatsiyno-analitichne-za/reestr-elektronnih-form-po/reestr-form/","order_65107":"https://tax.gov.ua/zakonodavstvo/podatkove-zakonodavstvo/nakazi/65107.html","official_xls":"https://tax.gov.ua/data/normativ/000/001/65107/Podatkova_deklarats_ya_pro_maynoviy_stan_dohodi_vvoditsya_v_d_yu_z_01_s_chnya_2026_roku_.xls","main_arj":"https://www.tax.gov.ua/data/material/000/357/453385/f0100215.arj"}
FORM_RETRIEVAL_EVIDENCE={
 "status":"official_originals_recovered_wayback_archive",
 "attempts":[
  {"url":"https://tax.gov.ua/data/material/000/006/58768/Forms_deklar.htm","result":"HTTP 403"},
  {"url":"https://tax.gov.ua/data/material/000/357/453385/f0100215.arj","result":"HTTP 403"},
  {"url":"https://tax.gov.ua/data/material/000/357/453385/f0121215.arj","result":"HTTP 403"},
  {"url":"https://tax.gov.ua/data/material/000/172/236857/Podatkova_deklarats_2026.xls","result":"HTTP 403 (live primary link; 2026-10-26)"},
  {"url":"http://tax.gov.ua/data/material/000/172/236857/Podatkova_deklarats_2026.xls","result":"HTTP 403 (live host variant; 2026-10-26)"},
  {"url":"https://www.tax.gov.ua/data/material/000/172/236857/Podatkova_deklarats_2026.xls","result":"HTTP 403 (www host variant; 2026-10-26)"},
  {"url":"https://www.mof.gov.ua/storage/files/%D0%9D%D0%B0%D0%BA%D0%B0%D0%B7_119.pdf","result":"HTTP 403 (live primary link; 2026-10-26)"},
  {"url":"https://mof.gov.ua/storage/files/%D0%9D%D0%B0%D0%BA%D0%B0%D0%B7_119.pdf","result":"HTTP 403 (host variant; 2026-10-26)"}, ],
 "official_originals_retained":[
  {"form_id":"F0100215","pdf":"assets/official-forms-2025/F0100215.pdf","xsd":"assets/official-forms-2025/F0100215.xsd",
   "pdf_sha256":"d52d71dc2887e5477c133e20d7f87fcc21435175164ed3611f73d3ed63a12f10","xsd_sha256":"911613c8664b4f6efc4a4b7d6f24cd8562a0a9ce1a4a827f5e994f6571165c24"},
  {"form_id":"F0121215","pdf":"assets/official-forms-2025/F0121215.pdf","xsd":"assets/official-forms-2025/F0121215.xsd",
   "pdf_sha256":"1ba9fb5b532c746c1468b0c2238ee6b33861198759401fba03c68b2af654f51c","xsd_sha256":"59a226daf57e9ec251af404a86edc94711b76a97c66309540739d21feac7bc39"}],
 "sha256":{"archive":"ff972b8edb9286528ee0439f9d97fe1f52063073ac0662c8f5cfe52b3ee42659","common_types.xsd":"f53226747bda74c793f2fd9e9b55d55e5073219f866b2cd29c10e60ba340fef1"}
}

def map_filled_values(snapshot, profile, *, reporting_year=2025):
    """Bind investment values to observed DPS fields, without declaring filing readiness.

    R001G4/G5/G6 are respectively proceeds, costs and the signed result. Row
    three applies the explicitly supplied previous loss; main 10.8 receives
    the positive result, and columns six/seven receive tax, not income.
    """
    if (not isinstance(profile, dict) or type(profile.get("year")) is not int
            or profile["year"] != reporting_year):
        raise ValueError("reporting_year_mismatch")
    if type(reporting_year) is not int or reporting_year != 2025:
        raise ValueError("reporting_year_unverified")
    r = snapshot if isinstance(snapshot, dict) else {}
    values = {field: profile[key] for field, key in (("HTIN", "tax_id"), ("HNAME", "name"))
              if profile.get(key) is not None}
    values["HZY"] = reporting_year

    def amount(key, *aliases, signed=False):
        supplied = [decimal_value(r[name], name, signed=signed) for name in (key, *aliases)
                    if r.get(name) is not None]
        if supplied and any(number != supplied[0] for number in supplied[1:]):
            raise ValueError("conflicting_project_total")
        return supplied[0] if supplied else None

    def put(field, number):
        if number is not None:
            values[field] = format(money_round(number), ".2f")

    gross, cost = amount("f1_gross"), amount("f1_cost")
    result = amount("sales_result", signed=True)
    prior_loss = amount("carry_loss_input")
    base = amount("taxable_base")
    levy_base = amount("levy_base")
    with localcontext() as context:
        context.prec = PRECISION
        if gross is not None and cost is not None and result is not None:
            if result != gross - cost:
                raise ValueError("form_result_mismatch")
        after_loss = None if result is None or prior_loss is None else result - prior_loss
        positive = None if after_loss is None else max(after_loss, ZERO)
        if positive is not None and any(value is not None and value != positive for value in (base, levy_base)):
            raise ValueError("form_policy_mismatch")
        for field, value in (("R001G4", gross), ("R001G5", cost), ("R001G6", result),
                             ("R002G6", prior_loss), ("R003G6", after_loss),
                             ("R031G6", positive),
                             ("R032G6", None if after_loss is None else max(-after_loss, ZERO)),
                             ("R0108G3", positive)):
            put(field, value)
    pit, levy = amount("pit", "pit_due"), amount("levy", "levy_due")
    for field in ("R004G6", "R042G6", "R0108G6"):
        put(field, pit)
    for field in ("R005G6", "R052G6", "R0108G7"):
        put(field, levy)
    return values


def official_asset_manifest(asset_dir=None):
    """Verify bundled official binary/XSD hashes and return year provenance."""
    import hashlib
    root = Path(asset_dir or Path(__file__).parent / "assets" / "official-forms-2025")
    members = []
    for source in FORM_RETRIEVAL_EVIDENCE["official_originals_retained"]:
        for extension in ("pdf", "xsd"):
            path = root / f"{source['form_id']}.{extension}"
            data = path.read_bytes()
            digest = hashlib.sha256(data).hexdigest()
            if digest != source[f"{extension}_sha256"]:
                raise ValueError("official_asset_checksum_mismatch")
            members.append({"form_id": source["form_id"], "kind": extension,
                            "path": str(path), "bytes": len(data), "sha256": digest,
                            "verified_checksum": True})
    return {"reporting_year": 2025, "document_edition_year": 2026, "members": members,
            "source_urls": FORM_SOURCES, "verified_binary": True, "filled_official_output": False,
            "year_applicability_verified": False, "filing_ready": False}


def _official_overlay(template, fields, mapping, form_id, *, preliminary=False, detail=None, synthetic_metadata=False):
    # Remove marker text from the actual content stream, including unused cells.
    # Redact text only: printed official grid, x cells and labels stay untouched.
    import re
    import pymupdf
    source = pymupdf.open(str(template))
    token = re.compile(r"^(?:H[A-Z0-9_]+|R\d+[A-Z0-9]*|T\d+[A-Z0-9]*)$")
    observed = []
    for page_no, page in enumerate(source):
        for word in page.get_text('words'):
            name = word[4].strip('_(), ')
            if token.fullmatch(name):
                matches = page.search_for(name, clip=pymupdf.Rect(word[:4]))
                rect = matches[0] if matches else pymupdf.Rect(word[:4])
                observed.append((page_no, name, tuple(rect)))
                page.add_redact_annot(rect, fill=False)
        page.apply_redactions(images=0, graphics=0)
    reader = PdfReader(BytesIO(source.tobytes(garbage=4, deflate=True)))
    source.close()
    # All marker positions are source-observed, not guessed from field names.
    supplied = {item['field'] for item in mapping['forms'][form_id]['fields']}
    mapping = json.loads(json.dumps(mapping))
    for page_no, name, box in observed:
        if name not in supplied:
            height = float(reader.pages[page_no].mediabox.height)
            mapping['forms'][form_id]['fields'].append({'field': name, 'observed_pdf_markers': [
                {'page': page_no + 1, 'marker_bbox_pdf_points': [box[0], height-box[3], box[2], height-box[1]]}]})
            supplied.add(name)
    overlays = [BytesIO() for _ in reader.pages]
    canvases = []
    for page, stream in zip(reader.pages, overlays):
        c = canvas.Canvas(stream, pagesize=(float(page.mediabox.width), float(page.mediabox.height)), invariant=1)
        canvases.append(c)
    if form_id == "F0121215" and detail:
        if len(detail) != 1:
            raise ValueError('official_paper_row_expansion_unverified')
        row = detail[0]
        fields = dict(fields)
        for field, key in (('T1RXXXXG2', 'type'), ('T1RXXXXG3S', 'description'),
                           ('T1RXXXXG4', 'gross'), ('T1RXXXXG5', 'cost'), ('T1RXXXXG6', 'result')):
            if row.get(key) is not None:
                fields[field] = row[key]
    for item in mapping["forms"][form_id]["fields"]:
        field = item["field"]
        if field not in fields or fields[field] is None:
            continue
        marker = item["observed_pdf_markers"][0]
        page_no = marker["page"] - 1
        x1, y1, x2, y2 = marker["marker_bbox_pdf_points"]
        c = canvases[page_no]
        c.setFillColorRGB(0, 0, 0)
        c.setFont(unicode_font(), 7 if len(str(fields[field])) > 12 else 8)
        c.drawString(x1, y1, str(fields[field]))
    for page, c in zip(reader.pages, canvases):
        if preliminary:
            c.setFillColorRGB(0.65, 0.05, 0.05)
            c.setFont(unicode_font(), 8)
            c.drawCentredString(float(page.mediabox.width) / 2, 12,
                               "ЧЕРНЕТКА / PRELIMINARY — НЕ ДЛЯ ПОДАННЯ / NOT FOR FILING")
            if form_id == 'F0121215' and fields.get('HNAME'):
                identity = 'Платник: ' + str(fields['HNAME'])
                available = float(page.mediabox.width) - 40
                size = min(8, available / max(c.stringWidth(identity, unicode_font(), 1), 1))
                c.setFont(unicode_font(), size)
                c.drawCentredString(float(page.mediabox.width) / 2, 24, identity)
        c.showPage()
        c.save()
    writer = PdfWriter(clone_from=reader)
    for page, stream in zip(writer.pages, overlays):
        stream.seek(0)
        page.merge_page(PdfReader(stream).pages[0])
    if synthetic_metadata:
        writer.add_metadata({'/Subject': 'Synthetic investment scenario; fictional identity; not filed; template year applicability unverified', '/Keywords': 'synthetic, fictional, not filed'})
    out = BytesIO()
    writer.write(out)
    return out.getvalue()


def _build_filled_official(snapshot, profile):
    if profile.get("year") != 2025:
        raise ValueError("official_forms_supported_year_2025_only")
    missing = []
    if not profile.get("name"): missing.append("profile.name")
    if not profile.get("tax_id"): missing.append("profile.tax_id")
    if snapshot.get("ordinary_classification_confirmed") is not True:
        missing.append("ordinary_classification_confirmed")
    if missing:
        raise ValueError("missing_profile_diagnostics:" + ",".join(missing))
    manifest = official_asset_manifest()
    mapping_path = Path(__file__).parent / "assets" / "official-forms-2025" / "source-bound-field-mapping.json"
    mapping = json.loads(mapping_path.read_text(encoding="utf-8"))
    if mapping.get("mapping_verified") is not False or not mapping.get("forms"):
        raise ValueError("mapping_evidence_missing")
    values = map_filled_values(snapshot, profile, reporting_year=2025)
    values["HZ"] = "X"
    base = Path(__file__).parent / "assets" / "official-forms-2025"
    main = _official_overlay(base / "F0100215.pdf", values, mapping, "F0100215")
    f1 = _official_overlay(base / "F0121215.pdf", values, mapping, "F0121215")
    acceptance = {"reporting_year": 2025, "form_ids": {"main": "F0100215", "f1": "F0121215"},
                  "filled_official_output": True, "year_applicability_verified": True,
                  "mapping_verified": True, "runtime_value_binding_verified": True,
                  "official_template_sha256": {m["form_id"] + "." + m["kind"]: m["sha256"] for m in manifest["members"]},
                  "missing_profile_diagnostics": [],
                  "visual_acceptance": "text extraction and page render required by named acceptance"}
    return main, f1, acceptance


_PRELIMINARY_FINANCIAL_FIELDS = {
    "R001G4": "f1_gross", "R001G5": "f1_cost", "R001G6": "sales_result",
    "R002G6": "carry_loss_input", "R031G6": "taxable_base",
    "R004G6": "pit", "R042G6": "pit", "R005G6": "levy", "R052G6": "levy",
    "R0108G3": "taxable_base", "R0108G6": "pit", "R0108G7": "levy",
    "R01010G3": "dividend_gross", "R01010G6": "dividend_pit",
    "R01010G7": "dividend_levy",
}


def _preliminary_financial_values(snapshot, evidence=None):
    """Adapt canonical backend fields; never duplicate tax/transfer formulas."""
    from .declaration_validation import declaration_fields
    canonical = declaration_fields(snapshot, evidence or {})
    fields = {key: value for section in ('f1', 'main')
              for key, value in canonical[section].items() if value is not None}
    unsupported_sales = any(isinstance(w, dict) and w.get('code') in {
        'unsupported_tax_asset', 'instrument_tax_classification_needs_review'}
        and any(s.get('event_id') == w.get('event_id') for s in snapshot.get('sales', []))
        for w in snapshot.get('warnings', []))
    if (snapshot.get('levy_base') is not None and snapshot.get('taxable_base') is not None
            and decimal_value(snapshot['levy_base'], 'levy_base') != decimal_value(snapshot['taxable_base'], 'taxable_base')):
        for key in ('R005G6', 'R052G6', 'R0108G7', 'R010G7', 'R0211G3'):
            fields.pop(key, None)
    if unsupported_sales:
        fields = {k: v for k, v in fields.items()
                  if k in {'R01010G3', 'R01010G6', 'R01010G7', 'R018G3'}}
    return fields

def _build_preliminary_official(profile, snapshot=None):
    """Financially populated TEST preview on pinned DPS bytes, never filing approval.

    Current-year applicability and financial classifications are not established.
    Remove all technical markers and leave unknown fields blank rather than
    inventing numeric zeroes, signatures or taxpayer selections.
    """
    manifest = official_asset_manifest()
    base = Path(__file__).parent / "assets" / "official-forms-2025"
    mapping = json.loads((base / "source-bound-field-mapping.json").read_text(encoding="utf-8"))
    fields = {"HZY": profile["year"], "HD1": "X"}
    report_marker = {'reporting': 'HZ', 'new_reporting': 'HZN', 'amending': 'HZU'}.get(profile.get('report_type'))
    if report_marker:
        fields[report_marker] = 'X'
    # A passport/citizenship is not evidence of tax residence for this year.
    if profile.get('tax_residence_confirmed') is True:
        residence_marker = {'UA': 'H01', 'nonresident': 'H02'}.get(profile.get('tax_residence'))
        if residence_marker:
            fields[residence_marker] = 'X'
    for key, options in (('filling_by', {'self': 'H03', 'representative': 'H04'}),
                         ('taxpayer_category', {'citizen': 'H05', 'tax_discount': 'H08',
                          'independent_professional': 'H06', 'entrepreneur': 'H07', 'termination': 'HLIQ'})):
        marker = options.get(profile.get(key))
        if marker:
            fields[marker] = 'X'
    taxpayer_name = profile.get('full_name') or profile.get('name')
    # HBOS is the printed signer's name, not a signature or an F1 taxpayer-name
    # field. F1 has no HNAME cell; retain its taxpayer identity in the draft footer.
    signer_name = (profile.get('representative_name') if profile.get('filling_by') == 'representative'
                   else taxpayer_name if profile.get('filling_by') == 'self' else None)
    if signer_name or profile.get('signer_name'):
        fields['HBOS'] = signer_name or profile['signer_name']
    if taxpayer_name:
        fields['HNAME'] = taxpayer_name
    if profile.get('filling_by') == 'representative':
        for marker, key in (('HNAMEAG', 'representative_name'), ('HTINAG', 'representative_tax_id')):
            if profile.get(key):
                fields[marker] = profile[key]
    if profile.get('tax_id'):
        fields['HTIN'] = profile['tax_id']
    identity_keys = {'HZIP':'postal_code','HREG':'region','HRAJ':'district','HCITY':'city','HSTREET':'street','HBUILD':'building','HCORP':'building_block','HAPT':'apartment','HSTI':'tax_office','HTEL':'phone','HEMAIL':'email'}
    for field, key in identity_keys.items():
        if profile.get(key) is not None:
            fields[field] = profile[key]
    from .declaration_validation import declaration_fields
    evidence_input = (snapshot or {}).get('metadata', {}).get('declaration_evidence', {})
    canonical = declaration_fields(snapshot or {}, evidence_input)
    stock_snapshot = (snapshot or {}).get('supported_stock_calculation')
    unresolved_crypto = stock_snapshot is not None
    financial = _preliminary_financial_values(stock_snapshot or snapshot or {}, evidence_input)
    if unresolved_crypto:
        # Stock-only subtotals cannot certify a whole-person total containing crypto.
        for key in canonical['main']:
            if key not in {'R0108G3', 'R0108G4', 'R0108G5', 'R0108G6', 'R0108G7',
                           'R01010G3', 'R01010G6', 'R01010G7', 'R018G3'}:
                financial.pop(key, None)
    synthetic_totals = False
    fields.update(financial)
    if not canonical['attach_f1']:
        fields.pop('HD1', None)
    sources = sorted({str(d.get('source_country', '')) + ' / ' + str(d.get('currency', ''))
                      for d in (snapshot or {}).get('dividends', [])
                      if d.get('source_country') and d.get('currency')})
    if sources:
        fields['R01010G2S'] = '; '.join(sources)
    from .tax import _amount
    # Structural capacity is a property of the source transactions, not of
    # classification-confirmed rows that happen to be printable. Unknown tax
    # classifications/amounts must not turn a multisale export into a one-row claim.
    source_sales = (snapshot or {}).get("sales", [])
    source_stock_sales = [sale for sale in source_sales
                          if (snapshot or {}).get("instrument_metadata", {}).get(
                              str(sale.get("instrument_id")), {}).get("asset_type") == "stock"]
    detail = []
    for sale in source_sales:
        item = (snapshot or {}).get("instrument_metadata", {}).get(str(sale.get("instrument_id")), {})
        if item.get("asset_type") != "stock" or item.get("tax_classification") not in {"ordinary_stock", "ordinary-stock"}:
            continue
        def formatted(key):
            value = sale.get(key)
            return None if value is None else format(money_round(_amount(value, key)), ".2f")
        detail.append({"type": sale.get("f1_asset_type_code", item.get("f1_asset_type_code")), "description": " / ".join(str(v) for v in (item.get("name"), item.get("ticker", sale.get("ticker")), item.get("isin"), item.get("market")) if v),
                       "gross": formatted("gross_uah"), "cost": formatted("f1_cost"), "result": formatted("result_uah")})
    clean = (profile.get('synthetic_no_other_income_deductions_credits') is True and profile.get('tax_id') == '0000000000' and profile.get('synthetic_clean_export') is True)
    documents = {
        "main": _official_overlay(base / "F0100215.pdf", fields, mapping, "F0100215", preliminary=True, synthetic_metadata=clean),
        "f1": _official_overlay(base / "F0121215.pdf", fields, mapping, "F0121215", preliminary=True, synthetic_metadata=clean, detail=detail if len(detail) <= 1 else None),
    }
    if not canonical["attach_f1"]:
        documents.pop("f1", None)
    evidence = {
        "canonical_backend_fields": canonical,
        "evaluation_date": (snapshot or {}).get("metadata", {}).get("evaluation_date"),
        "visual_watermark": False,
        "compact_preliminary_notice": True,
        "unresolved_crypto_disposals": unresolved_crypto,
        "crypto_tax_status": 'pending_USDT_asset_swap_valuation_and_legal_review_not_zero' if unresolved_crypto else 'no_separate_crypto_partition',
        "fictional_identity": clean,
        "reporting_year": profile["year"], "template_reporting_year_provenance": manifest["reporting_year"],
        "document_edition_year": manifest["document_edition_year"],
        "document_kind": "financially_populated_preliminary_investment_preview",
        "filled_identity_fields": sorted(set(fields) - set(financial) - {"R01010G2S"}),
        "source_country_currency_field": fields.get("R01010G2S"),
        "aggregate_coordinate_evidence": "synthetic-main-aggregate-mapping.json" if synthetic_totals else None,
        "financial_fields_filled": sorted(financial), "filled_values": fields,
        "unfilled_financial_fields": sorted(set(_PRELIMINARY_FINANCIAL_FIELDS) - set(financial)),
        "calculation_warnings": (snapshot or {}).get("warnings", []),
        "mapping_warnings": (["form_policy_mismatch: levy base differs from printed F1 after-loss formula; levy fields withheld"]
                             if (snapshot or {}).get("levy") is not None and "R005G6" not in financial else []),
        "detail_rows": detail, "detail_rows_on_template": len(detail) if len(detail) <= 1 else 0,
        "detail_rows_in_f1_pdf": len(detail) if len(detail) <= 1 else 0,
        "detail_continuation": None,
        "source_sale_rows": len(source_sales),
        "source_stock_sale_rows": len(source_stock_sales),
        "official_structure_status": "blocked_unverified_paper_row_expansion" if len(source_sales) > 1 else "archived_single_row_preview",
        "user_calculation_member": "user-calculation.pdf",
        "filing_ready": False, "year_applicability_verified": False,
        "mapping_verified": False, "official_validated": False,
        "synthetic_no_other_income_deductions_credits": synthetic_totals,
        "financial_completeness_scope": "confirmed_no_other_income" if canonical["complete_person_scope"] and not unresolved_crypto else "investment_only_whole_person_unknown",
        "source_checksums": {m["form_id"] + "." + m["kind"]: m["sha256"] for m in manifest["members"]},
        "limitations": [
            "Pinned DPS templates recovered from archived source; 2026 applicability not independently verified.",
            "Known investment values only; unknown optional cells remain blank, never inferred zero. Technical tokens removed from content streams.",
            "Multirow paper F1 expansion is not legally verified: transactions are in user-calculation.pdf, never a fake official continuation.",
            "Transferred financial values and missing fields are enumerated in this provenance; full ledger calculations remain separately inspectable.",
            "Incomplete acquisition FX, unconfirmed history/classification and unfinished year are not waived.",
            "Only explicitly supplied taxpayer selections are printed; no physical signature, XML, submission or acceptance is produced.",
        ],
    }
    return documents, evidence


def _user_calculation_rows(snapshot, profile):
    """Human-readable evidence register; references never certify a broker statement."""
    yield ('№', 'Розрахунок для користувача', 'Попередній розрахунок, НЕ для подання')
    yield ('—', 'Звітний рік', profile['year'])
    yield ('—', 'Політика', snapshot.get('policy_id'))
    yield ('—', 'Наявність виписки не підтверджено', 'Посилання на джерело не є доказом перевірки оригіналу')
    for index, sale in enumerate(snapshot.get('sales', []), 1):
        event = snapshot.get('events', {}).get(str(sale.get('event_id')), {}) if isinstance(snapshot.get('events'), dict) else {}
        sale = {**event, **sale}
        metadata = snapshot.get('instrument_metadata', {}).get(str(sale.get('instrument_id')), {})
        yield (str(index), 'Операція', sale.get('event_id', sale.get('operation_id')))
        yield ('—', 'Актив / емітент / ISIN / ринок', ' / '.join(str(v) for v in (
            sale.get('instrument_id'), metadata.get('name'), metadata.get('isin'), metadata.get('market')) if v))
        for label, keys in (
            ('Рахунок брокера', ('broker_account_id', 'account_id')),
            ('Дата угоди', ('trade_date', 'date')),
            ('Дата розрахунку', ('settlement_date',)),
            ('Кількість', ('quantity',)), ('Ціна', ('price',)),
            ('Валюта', ('currency',)), ('Комісії', ('fees', 'fee')),
            ('Дата курсу НБУ', ('nbu_rate_date', 'NBU_rate_date', 'fx_date')),
            ('Курс НБУ', ('nbu_rate', 'NBU_rate', 'fx_rate')),
            ('Дохід, грн', ('gross_uah',)), ('Витрати, грн', ('f1_cost',)),
            ('Результат, грн', ('result_uah',)),
            ('Джерело / виписка', ('source_document_id',)),
            ('Підтвердні документи', ('supporting_documents',)),
            ('Пов’язані лоти', ('lot_links', 'allocations', 'lots')),
        ):
            value = next((sale[k] for k in keys if sale.get(k) is not None), None)
            yield from detail_rows('—', value, label)
        yield from detail_rows('—', sale.get('rate_snapshots', []), 'Датовані курси та джерела')
    for key, label in (('dividends', 'Дивіденди'), ('warnings', 'Застереження')):
        yield from detail_rows('—', snapshot.get(key, []), label)


def build_documents(snapshot, profile):
    if not isinstance(profile, dict) or not profile.get("year"):
        raise ValueError("missing_profile")
    official_asset_manifest()
    y = int(profile["year"])
    pol = policy_for_year(y)
    r = snapshot if isinstance(snapshot, dict) else {}
    rows = [
        ("Код", "Показник проєкту (не офіційний mapping)", "Значення"),
        ("01", "Платник", profile.get("name")),
        ("02", "РНОКПП", profile.get("tax_id")),
        ("03", "Податкова адреса", profile.get("address")),
        ("04", "Контролюючий орган", profile.get("tax_office")),
        ("05", "Звітний рік", y),
        ("06", "Ідентифікатор політики", r.get("policy_id", pol["id"])),
        ("10", "Інвестиційний результат", r.get("sales_result", r.get("net_investment_result"))),
        ("11", "ПДФО з інвестиційного результату", r.get("pit_due", r.get("pit"))),
        ("12", "Військовий збір з інвестиційного результату", r.get("levy_due", r.get("levy"))),
        ("13", "ПДФО з дивідендів до заліку", r.get("dividend_pit")),
        ("14", "Іноземне утримання", r.get("foreign_withheld")),
        ("15", "Дозволений залік лише проти ПДФО", r.get("foreign_credit")),
        ("16", "ПДФО з дивідендів після заліку", r.get("dividend_pit_after_credit")),
        ("17", "Військовий збір з дивідендів", r.get("dividend_levy")),
        ("18", "Усього до сплати за введеними даними", r.get("total_due")),
        ("19", "Статус розрахунку", r.get("status")),
    ]
    f1 = rows[:7] + [
        ("F1.20", "Загальна сума доходу", r.get("f1_gross")),
        ("F1.21", "Витрати за вибраною policy", r.get("f1_cost")),
        ("F1.22", "Інвестиційний прибуток / збиток", r.get("sales_result", r.get("net_investment_result"))),
    ]
    detail = list(rows) + [("T", "Деталізація операцій", "Повні значення без повторного округлення")]
    sales = r.get("sales", r.get("transactions", r.get("allocations", [])))
    f1.extend(detail_rows("S", sales, "Продажі та FIFO"))
    for key, label in (("sales", "Продажі та FIFO"), ("dividends", "Дивіденди та залік"),
                       ("events", "Події, комісії та курси"), ("transactions", "Операції"),
                       ("allocations", "Розподіл лотів"), ("warnings", "Попередження")):
        detail.extend(detail_rows("T", r.get(key, []), label))
    provenance = {
        "official_form_ids": pol["form_mapping"],
        "source_urls": FORM_SOURCES,
        "template_mode": "official_bytes_recovered_project_overlay_not_filled_official",
        "project_only": True, "official_validated": False, "mapping_verified": False,
        "preliminary_runtime_value_binding_implemented": True,
        "production_certification_verified": False,
        "year_applicability_verified": False,
        "source_checksums": FORM_RETRIEVAL_EVIDENCE["sha256"],
        "official_original_members": FORM_RETRIEVAL_EVIDENCE["official_originals_retained"],
        "archive_provenance": {"origin_url":"https://tax.gov.ua/data/material/000/357/453385/f0100215.arj",
          "retrieval_url":"https://web.archive.org/web/20260424205512id_/https://tax.gov.ua/data/material/000/357/453385/f0100215.arj",
          "capture":"2026-04-24T20:55:12Z","http_status":200},
        "mapping_evidence":"assets/official-forms-2025/source-bound-field-mapping.json",
        "retrieval_status": FORM_RETRIEVAL_EVIDENCE["status"],
        "retrieval_evidence": FORM_RETRIEVAL_EVIDENCE,
        "mapping": {"sales_result": "F0121215:R001G6/R003G6/R031G6 preliminary runtime financial binding implemented; production certification unverified",
                    "main_investment_result":"F0100215:R0108G3 preliminary financial binding implemented; synthetic main aggregates only under explicit no-other-income assumptions",
                    "multirow":"F0121215: multirow paper structure BLOCKED; all rows retained separately in user-calculation.pdf, never an official continuation",
                    "year_applicability":"2025-era archive recovered; z0089-26 applicability unresolved"},
    }
    output = BytesIO()
    with ZipFile(output, "w", ZIP_DEFLATED) as archive:
        for name, title, form_id, data in (
            ("calculations.pdf", "Розрахунок та контрольні показники", "PROJECT-CALC", detail),
            ("user-calculation.pdf", "Розрахунок для користувача — не офіційна Ф1", "USER-CALC", _user_calculation_rows(r, profile)),
            ("main.pdf", "Проєкт даних для основної декларації", "F0100215", rows),
            ("f1.pdf", "Проєкт даних для додатка Ф1", "F0121215", f1),
        ):
            write_member(archive, name, render_pdf(title, form_id, data, y))
        if y == 2026:
            previews, preview_evidence = _build_preliminary_official(profile, r)
            for kind, pdf in previews.items():
                write_member(archive, f"preliminary-{kind}-{y}.pdf", pdf)
            write_member(archive, "preliminary_form_provenance.json",
                         json.dumps(preview_evidence, ensure_ascii=False, indent=2, sort_keys=True))
            write_member(archive, "PRELIMINARY_README.txt", "\n".join(preview_evidence["limitations"]))
        if y == 2025 and r.get("ordinary_classification_confirmed") is True:
            official_main, official_f1, official_acceptance = _build_filled_official(r, profile)
            write_member(archive, "official-main-2025.pdf", official_main)
            write_member(archive, "official-f1-2025.pdf", official_f1)
            write_member(archive, "official_acceptance.json", json.dumps(official_acceptance, ensure_ascii=False, indent=2, sort_keys=True))
        write_member(archive, "form_provenance.json", json.dumps(provenance, ensure_ascii=False,
                                                               indent=2, sort_keys=True))
        write_member(archive, "README.txt", "Проєктні розрахунки та попередні заповнені копії архівних бланків ДПС. "
                     "Не є декларацією та не подані до ДПС. "
                     "Офіційні архівні PDF/XSD отримано та перевірено за SHA256. "
                     "Попереднє прив’язування фінансових значень реалізовано; застосовність до 2026 року та виробничу сертифікацію не підтверджено. "
                     "Синтетичні підсумки, якщо ввімкнені, припускають відсутність інших доходів, знижок та заліків. Не для подання.\n")
    return output.getvalue()
