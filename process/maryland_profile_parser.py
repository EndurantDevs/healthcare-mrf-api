# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Pure HTML parser for Maryland Board of Physicians (MBP) Practitioner Profile pages."""

from __future__ import annotations

import html
import re
from typing import Any

from process.socrata_license_roster import clean_roster_text, parse_iso_or_mdy_date

_TAG_RE = re.compile(r"<[^>]+>")
_BR_RE = re.compile(r"<br\s*/?>", re.IGNORECASE)
_SPAN_OPEN_ID_RE = re.compile(r'<span\b[^>]*\bid=["\']([^"\']+)["\'][^>]*>', re.IGNORECASE)
_SPAN_TAG_RE = re.compile(r"<(/?)span\b[^>]*>", re.IGNORECASE)
_TR_RE = re.compile(r"<tr[^>]*>(.*?)</tr>", re.IGNORECASE | re.DOTALL)
_TD_RE = re.compile(r"<td[^>]*>(.*?)</td>", re.IGNORECASE | re.DOTALL)
_TBODY_RE = re.compile(r"<tbody[^>]*>(.*?)</tbody>", re.IGNORECASE | re.DOTALL)
_YEAR_RE = re.compile(r"\b((?:19|20)[0-9]{2})\b")
_DR_PREFIX_RE = re.compile(r"^\s*Dr\.?\s+", re.IGNORECASE)
_CREDENTIAL_SUFFIX_RE = re.compile(r",?\s*\b(?:M\.?D\.?|D\.?O\.?)\s*$", re.IGNORECASE)
_GENERATIONAL_SUFFIX_RE = re.compile(r"(?:,\s*|\s+)(Jr\.?|Sr\.?|II|III|IV|V)\s*$", re.IGNORECASE)
_NO_INFO_SENTINELS = (
    "has not reported",
    "none reported",
    "no known disciplinary actions",
    "no pending charges",
    "no other public actions",
    "no malpractice",
    "no convictions",
    "not applicable",
    "n/a",
)


def _strip_tags(fragment: str) -> str:
    return clean_roster_text(html.unescape(_TAG_RE.sub(" ", fragment)))


def _span_lines(fragment: str) -> list[str]:
    collapsed = re.sub(r"[\r\n]+", " ", fragment)
    with_newlines = _BR_RE.sub("\n", collapsed)
    plain = html.unescape(_TAG_RE.sub(" ", with_newlines))
    return [clean_roster_text(line) for line in plain.splitlines() if clean_roster_text(line)]


def _is_sentinel_text(text_value: str) -> bool:
    lowered = text_value.casefold().strip(" .:")
    if not lowered:
        return True
    return any(sentinel_marker in lowered for sentinel_marker in _NO_INFO_SENTINELS)


def _clean_bracket_typo(text_value: str) -> tuple[str, bool]:
    """Repair mismatched bracket typos like '[General}' for display without altering raw text."""
    repaired = re.sub(r"\[([^\[\]{}]+)\}", r"[\1]", text_value)
    return repaired, repaired != text_value


def _extract_spans_by_id(html_text: str) -> dict[str, str]:
    spans_by_id: dict[str, str] = {}
    for open_match in _SPAN_OPEN_ID_RE.finditer(html_text):
        span_id = open_match.group(1)
        depth = 1
        end_pos = len(html_text)
        for tag_match in _SPAN_TAG_RE.finditer(html_text, open_match.end()):
            depth += -1 if tag_match.group(1) else 1
            if depth == 0:
                end_pos = tag_match.start()
                break
        spans_by_id[span_id] = html_text[open_match.end() : end_pos]
    return spans_by_id


def _extract_section_between_anchors(html_text: str, anchor_id: str, next_anchor_ids: tuple[str, ...]) -> str:
    start_match = re.search(rf'<a\b[^>]*\b(?:id|name)=["\']{re.escape(anchor_id)}["\']', html_text, re.IGNORECASE)
    if not start_match:
        return ""
    start_pos = start_match.end()
    end_pos = len(html_text)
    for next_id in next_anchor_ids:
        next_match = re.search(
            rf'<(?:a|div)\b[^>]*\b(?:id|name)=["\']{re.escape(next_id)}["\']',
            html_text[start_pos:],
            re.IGNORECASE,
        )
        if next_match:
            end_pos = min(end_pos, start_pos + next_match.start())
    return html_text[start_pos:end_pos]


def _extract_table_rows(section_html: str) -> list[list[str]]:
    rows: list[list[str]] = []
    bodies = _TBODY_RE.findall(section_html)
    target = "\n".join(bodies) if bodies else section_html
    for tr_match in _TR_RE.finditer(target):
        cells = [_strip_tags(td_match.group(1)) for td_match in _TD_RE.finditer(tr_match.group(1))]
        non_empty_cells = [cell for cell in cells if cell and not _is_sentinel_text(cell)]
        if non_empty_cells:
            rows.append(non_empty_cells)
    return rows


def _parse_education(edu_html: str) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    current_school: str | None = None
    for line in _span_lines(edu_html):
        if _is_sentinel_text(line):
            continue
        if line.casefold().startswith("graduation year:"):
            year_match = _YEAR_RE.search(line)
            grad_year = int(year_match.group(1)) if year_match else None
            if current_school:
                entries.append({"school_name": current_school, "graduation_year": grad_year})
                current_school = None
            continue
        if current_school:
            entries.append({"school_name": current_school, "graduation_year": None})
        current_school = line
    if current_school:
        entries.append({"school_name": current_school, "graduation_year": None})
    return entries


def _parse_header_from_spans(spans_by_id: dict[str, str]) -> dict[str, Any]:
    raw_name = _strip_tags(spans_by_id.get("Name", ""))
    without_cred = clean_roster_text(_CREDENTIAL_SUFFIX_RE.sub("", _DR_PREFIX_RE.sub("", raw_name)))
    suffix_match = _GENERATIONAL_SUFFIX_RE.search(without_cred)
    suffix = suffix_match.group(1).rstrip(".") if suffix_match else ""
    cleaned = clean_roster_text(without_cred[: suffix_match.start()]) if suffix_match else without_cred
    tokens = [tok.strip(".,") for tok in re.split(r"[\s-]+", cleaned) if tok.strip(".,")]
    return {
        "license_number": _strip_tags(spans_by_id.get("Lic_no", "")).upper(),
        "display_name": raw_name,
        "full_name_tokens": tokens,
        "suffix": suffix,
        "license_type": _strip_tags(spans_by_id.get("Lic_Type", "")),
        "status": _strip_tags(spans_by_id.get("Lic_Status", "")),
        "issue_date": parse_iso_or_mdy_date(_strip_tags(spans_by_id.get("Org_Lic_Date", ""))),
        "expiration_date": parse_iso_or_mdy_date(_strip_tags(spans_by_id.get("Expiration_Date", ""))),
        "extracted_date": parse_iso_or_mdy_date(_strip_tags(spans_by_id.get("Date_Extr", ""))),
        "licensure_pathway": _strip_tags(spans_by_id.get("Privacy_Flag_LP", "")) or None,
    }


def _parse_sensitive_panels(html_text: str) -> list[dict[str, Any]]:
    sensitive_specs = (
        ("DA", ("PC", "FINES", "MP", "CONV"), "Known Disciplinary Actions"),
        ("PC", ("FINES", "MP", "CONV"), "Pending Charges"),
        ("FINES", ("MP", "CONV"), "Other Public Actions or Fines"),
        ("MP", ("CONV", "Panel_Misc"), "Malpractice"),
        ("CONV", ("Panel_Misc", "X"), "Convictions"),
    )
    entries: list[dict[str, Any]] = []
    for anchor_id, next_ids, label in sensitive_specs:
        section_html = _extract_section_between_anchors(html_text, anchor_id, next_ids)
        rows = _extract_table_rows(section_html)
        if rows:
            summary = "; ".join(" — ".join(row) for row in rows)[:500]
            entries.append({"section": label, "summary": summary})
    return entries


def parse_md_profile_html(html_text: str) -> dict[str, Any]:
    """Parse one Maryland MBP Profile.aspx HTML document into structured sections."""
    spans_by_id = _extract_spans_by_id(html_text)
    header = _parse_header_from_spans(spans_by_id)
    if not header["license_number"]:
        if "<!-- md_profile_not_found -->" in html_text:
            return {"found": False, "header": header}
        raise ValueError("maryland_profile_unrecognized_document")
    pgt_html = _extract_section_between_anchors(html_text, "PGT", ("SBC", "SDPA", "Panel_HP"))
    sbc_html = _extract_section_between_anchors(html_text, "SBC", ("SDPA", "Panel_HP", "Panel_OtherStates"))
    sdpa_html = _extract_section_between_anchors(html_text, "SDPA", ("Panel_HP", "HP", "Panel_OtherStates"))
    hp_html = _extract_section_between_anchors(html_text, "HP", ("Panel_OtherStates", "ML", "Panel_Phy_Nat_SA"))
    ml_html = _extract_section_between_anchors(html_text, "ML", ("Panel_Phy_Nat_SA", "Panel_ASET", "DA"))

    training_entries: list[dict[str, Any]] = []
    for cells in _extract_table_rows(pgt_html):
        institution = cells[0]
        raw_conc = cells[1] if len(cells) >= 2 else ""
        cleaned_conc, had_typo = _clean_bracket_typo(raw_conc)
        training_entries.append(
            {
                "institution": institution,
                "specialty": cleaned_conc or None,
                "raw_specialty": raw_conc or None,
                "bracket_typo_repaired": had_typo,
            }
        )

    certifications = []
    for cells in _extract_table_rows(sbc_html):
        cleaned_cert, had_typo = _clean_bracket_typo(cells[0])
        certifications.append({"name": cleaned_cert, "raw_name": cells[0], "bracket_typo_repaired": had_typo})

    specialties = []
    for cells in _extract_table_rows(sdpa_html):
        cleaned_spec, had_typo = _clean_bracket_typo(cells[0])
        specialties.append({"text": cleaned_spec, "raw_text": cells[0], "bracket_typo_repaired": had_typo})

    privileges = [{"name": cells[0]} for cells in _extract_table_rows(hp_html)]
    other_states = [cells[0] for cells in _extract_table_rows(ml_html)]
    primary_practice_lines = [
        line for line in _span_lines(spans_by_id.get("Prim_Prac", "")) if not _is_sentinel_text(line)
    ]

    return {
        "found": True,
        "header": header,
        "primary_practice_lines": primary_practice_lines,
        "education": _parse_education(spans_by_id.get("Edu", "")),
        "training": training_entries,
        "certifications": certifications,
        "specialties": specialties,
        "privileges": privileges,
        "other_state_licenses": other_states,
        "regulatory_actions": _parse_sensitive_panels(html_text),
    }
