# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Pure HTML parser for New Jersey Health Care Profile (NJHCP) physician pages."""

from __future__ import annotations

import html
import re
from typing import Any

from process.socrata_license_roster import clean_roster_text

_TAG_RE = re.compile(r"<[^>]+>")
_PAGE_TITLE_RE = re.compile(r'<div\s+class=["\']page-title["\'][^>]*>(.*?)</div>', re.IGNORECASE | re.DOTALL)
_H_NAME_RE = re.compile(r"<h[12][^>]*>(.*?)</h[12]>", re.IGNORECASE | re.DOTALL)
_DETAILS_PAIR_RE = re.compile(
    r'<div\s+class=["\']details-left["\'][^>]*>(.*?)</div>\s*'
    r'<div\s+class=["\']details-right["\'][^>]*>(.*?)</div>',
    re.IGNORECASE | re.DOTALL,
)
_ACCORDION_OPEN_RE = re.compile(
    r'<li[^>]*>\s*<a[^>]*>((?:(?!</?a\b).)*?)</a>\s*<div\s+class=["\']content["\'][^>]*>',
    re.IGNORECASE | re.DOTALL,
)
_DIV_TAG_RE = re.compile(r"<(/?)div\b[^>]*>", re.IGNORECASE)
_ALERT_DIV_RE = re.compile(r'<div\s+class=["\']alert["\'][^>]*>.*?</div>', re.IGNORECASE | re.DOTALL)
_H6_RE = re.compile(r"<h6[^>]*>(.*?)</h6>", re.IGNORECASE | re.DOTALL)
_TBODY_TR_RE = re.compile(r"<tbody[^>]*>(.*?)</tbody>", re.IGNORECASE | re.DOTALL)
_TR_RE = re.compile(r"<tr[^>]*>(.*?)</tr>", re.IGNORECASE | re.DOTALL)
_TD_RE = re.compile(r"<t[dh][^>]*>(.*?)</t[dh]>", re.IGNORECASE | re.DOTALL)
_P_RE = re.compile(r"<p[^>]*>(.*?)</p>", re.IGNORECASE | re.DOTALL)
_LAST_UPDATE_DATE_RE = re.compile(r"Last\s+update\s+([0-9]{2}-[0-9]{2}-[0-9]{4})", re.IGNORECASE)
_YEAR_PARENS_RE = re.compile(r"\(([12][0-9]{3})\)\s*$")
_SEARCH_ROW_RE = re.compile(
    r"PhysicianID\.value=([0-9]+)[^>]*>([^<]+)</a>.*?<td[^>]*>\s*(25M[AB][0-9]{8})\s*</td>",
    re.IGNORECASE | re.DOTALL,
)
_NO_INFO_SENTINELS = (
    "no response received from the practitioner",
    "none reported",
    "no board subcertifications reported",
    "no board certifications reported",
    "no nj disciplinary actions reported",
    "no new jersey imposed license limitations",
    "no hospital and health care facility privilege restrictions",
    "no out-of-state disciplinary actions reported",
    "no criminal convictions reported",
    "no locations reported",
    "not reported",
    "not provided",
)
_CREDENTIAL_SUFFIX_RE = re.compile(r",?\s*\b(?:M\.?D\.?|D\.?O\.?|D\.?P\.?M\.?)\s*$", re.IGNORECASE)


def _strip_tags(fragment: str) -> str:
    return clean_roster_text(html.unescape(_TAG_RE.sub(" ", fragment)))


def _is_sentinel_text(text_value: str) -> bool:
    lowered = text_value.casefold().strip(" .:")
    if not lowered:
        return True
    return any(sentinel_marker in lowered for sentinel_marker in _NO_INFO_SENTINELS)


def _parse_mdy_dash(raw_value: str) -> str | None:
    cleaned = clean_roster_text(raw_value)
    matched = re.fullmatch(r"([0-9]{2})-([0-9]{2})-([0-9]{4})", cleaned)
    if not matched:
        return None
    month, day, year = matched.group(1), matched.group(2), matched.group(3)
    return f"{year}-{month}-{day}"


def parse_nj_search_results(html_text: str) -> list[dict[str, str]]:
    """Extract (physician_id, display_name, license_number) rows from an NJHCP search page."""
    matches: list[dict[str, str]] = []
    seen_ids: set[str] = set()
    for matched in _SEARCH_ROW_RE.finditer(html_text):
        physician_id = matched.group(1).strip()
        if physician_id in seen_ids:
            continue
        seen_ids.add(physician_id)
        matches.append(
            {
                "physician_id": physician_id,
                "display_name": clean_roster_text(html.unescape(matched.group(2))),
                "license_number": matched.group(3).strip().upper(),
            }
        )
    return matches


def _extract_table_rows(section_html: str) -> list[list[str]]:
    rows: list[list[str]] = []
    for tbody_match in _TBODY_TR_RE.finditer(section_html):
        for tr_match in _TR_RE.finditer(tbody_match.group(1)):
            cells = [_strip_tags(td_match.group(1)) for td_match in _TD_RE.finditer(tr_match.group(1))]
            non_empty_cells = [cell for cell in cells if cell]
            if non_empty_cells:
                rows.append(non_empty_cells)
    return rows


def _extract_paragraphs(section_html: str) -> list[str]:
    without_alerts = _ALERT_DIV_RE.sub(" ", section_html)
    without_h6 = _H6_RE.sub(" ", without_alerts)
    return [
        cleaned
        for p_match in _P_RE.finditer(without_h6)
        if (cleaned := _strip_tags(p_match.group(1))) and not _is_sentinel_text(cleaned)
    ]


def _extract_section_as_of(section_html: str) -> str | None:
    h6_match = _H6_RE.search(section_html)
    if not h6_match:
        return None
    date_match = _LAST_UPDATE_DATE_RE.search(_strip_tags(h6_match.group(1)))
    return _parse_mdy_dash(date_match.group(1)) if date_match else None


def _parse_right_rail(html_text: str) -> dict[str, Any]:
    fields_by_label: dict[str, str] = {}
    for pair_match in _DETAILS_PAIR_RE.finditer(html_text):
        label = _strip_tags(pair_match.group(1)).rstrip(":").casefold()
        value = _strip_tags(pair_match.group(2))
        if label:
            fields_by_label[label] = value
    title_match = _PAGE_TITLE_RE.search(html_text)
    raw_name = _strip_tags(title_match.group(1)) if title_match else ""
    if not raw_name:
        h_name_match = _H_NAME_RE.search(html_text)
        raw_name = _strip_tags(h_name_match.group(1)) if h_name_match else ""
    if raw_name.casefold() in {"njhcp", "find a healthcare professional"}:
        raw_name = ""
    cleaned_name = clean_roster_text(_CREDENTIAL_SUFFIX_RE.sub("", raw_name))
    npi_raw = re.sub(r"[^0-9]", "", fields_by_label.get("npi number", ""))
    return {
        "display_name": raw_name,
        "cleaned_name": cleaned_name,
        "npi": int(npi_raw) if len(npi_raw) == 10 else None,
        "license_number": fields_by_label.get("nj license number", "").upper(),
        "initial_license_year": fields_by_label.get("initial license date", "") or None,
        "first_nj_licensure_year": fields_by_label.get("date of first nj licensure", "") or None,
        "status": fields_by_label.get("license status", ""),
    }


def _parse_education(section_html: str) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    for text_line in _extract_paragraphs(section_html):
        year_match = _YEAR_PARENS_RE.search(text_line)
        grad_year = int(year_match.group(1)) if year_match else None
        school_name = clean_roster_text(_YEAR_PARENS_RE.sub("", text_line)) if year_match else text_line
        if school_name:
            entries.append({"school_name": school_name, "graduation_year": grad_year})
    return entries


def _parse_gme(section_html: str) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    for cells in _extract_table_rows(section_html):
        if len(cells) < 2:
            continue
        sponsor = cells[0]
        if _is_sentinel_text(sponsor):
            continue
        completion_date = _parse_mdy_dash(cells[1]) if len(cells) >= 2 else None
        specialty = cells[2] if len(cells) >= 3 else (cells[1] if completion_date is None else "")
        entries.append(
            {
                "institution": sponsor,
                "completion_date": completion_date,
                "specialty": specialty or None,
            }
        )
    return entries


def _parse_certifications(section_html: str, *, cert_source: str, as_of: str | None) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    for cells in _extract_table_rows(section_html):
        raw_name = cells[0]
        if _is_sentinel_text(raw_name):
            continue
        is_abms_marked = raw_name.startswith("*")
        cleaned_name = clean_roster_text(raw_name.lstrip("*"))
        if not cleaned_name:
            continue
        cert_date = _parse_mdy_dash(cells[1]) if len(cells) >= 2 else None
        exp_raw = cells[2] if len(cells) >= 3 else ""
        exp_date = None if _is_sentinel_text(exp_raw) else (_parse_mdy_dash(exp_raw) or exp_raw)
        entries.append(
            {
                "name": cleaned_name,
                "abms_member_marker": is_abms_marked,
                "certification_source": cert_source,
                "certification_date": cert_date,
                "expiration": exp_date,
                "as_of": as_of,
            }
        )
    return entries


def _parse_simple_table_or_paragraphs(section_html: str) -> list[str]:
    table_values = [cells[0] for cells in _extract_table_rows(section_html) if not _is_sentinel_text(cells[0])]
    if table_values:
        return table_values
    return _extract_paragraphs(section_html)


_NJ_CERT_SECTION_BY_TITLE = {
    "board certifications": "board_certification",
    "board subcertifications": "board_subcertification",
    "self-reported board certifications": "self_reported_board_certification",
}
_NJ_SENSITIVE_TOKENS = (
    "disciplinary actions",
    "license limitations",
    "privilege restrictions",
    "criminal convictions",
)


def _append_nj_practice_section(
    parsed_by_section: dict[str, Any],
    title: str,
    title_key: str,
    content_html: str,
    as_of: str | None,
) -> None:
    if title_key == "field of medicine":
        parsed_by_section["specialties"].extend(
            {"text": area, "as_of": as_of} for area in _parse_simple_table_or_paragraphs(content_html)
        )
        return
    if title_key.startswith("languages other than english"):
        parsed_by_section["languages"].extend(
            lang
            for lang in _parse_simple_table_or_paragraphs(content_html)
            if not lang.casefold().startswith("last update")
        )
        return
    if title_key == "hospital privileges":
        parsed_by_section["privileges"].extend(
            {"name": hosp, "as_of": as_of} for hosp in _parse_simple_table_or_paragraphs(content_html)
        )
        return
    if title_key.startswith("medical school faculty appointments"):
        parsed_by_section["academic_appointments"].extend(
            {"institution": appt, "as_of": as_of} for appt in _parse_simple_table_or_paragraphs(content_html)
        )
        return
    if any(token in title_key for token in _NJ_SENSITIVE_TOKENS):
        action_items = _parse_simple_table_or_paragraphs(content_html)
        if action_items:
            parsed_by_section["regulatory_actions"].append(
                {"section": title, "summary": "; ".join(action_items)[:500], "as_of": as_of}
            )


def _append_nj_section(parsed_by_section: dict[str, Any], title: str, content_html: str) -> None:
    """Route one NJHCP accordion section into its normalized parsed profile bucket."""
    title_key = title.casefold()
    as_of = _extract_section_as_of(content_html)
    if title_key == "medical school":
        parsed_by_section["education"].extend(_parse_education(content_html))
        return
    if title_key == "graduate medical education":
        parsed_by_section["training"].extend(_parse_gme(content_html))
        return
    cert_source = _NJ_CERT_SECTION_BY_TITLE.get(title_key)
    if cert_source is not None:
        parsed_by_section["certifications"].extend(
            _parse_certifications(content_html, cert_source=cert_source, as_of=as_of)
        )
        return
    _append_nj_practice_section(parsed_by_section, title, title_key, content_html, as_of)


def _iter_accordion_sections(html_text: str) -> list[tuple[str, str]]:
    sections: list[tuple[str, str]] = []
    matches = list(_ACCORDION_OPEN_RE.finditer(html_text))
    for match_idx, open_match in enumerate(matches):
        section_title = _strip_tags(open_match.group(1))
        next_start = matches[match_idx + 1].start() if match_idx + 1 < len(matches) else len(html_text)
        depth = 1
        end_pos = next_start
        for tag_match in _DIV_TAG_RE.finditer(html_text, open_match.end(), next_start):
            depth += -1 if tag_match.group(1) else 1
            if depth == 0:
                end_pos = tag_match.start()
                break
        sections.append((section_title, html_text[open_match.end() : end_pos]))
    return sections


def parse_nj_profile_html(html_text: str) -> dict[str, Any]:
    """Parse one NJHCP DisplayPhysicianInfo HTML page into structured profile sections."""
    header = _parse_right_rail(html_text)
    if not header["license_number"]:
        if "<!-- nj_profile_not_found -->" in html_text:
            return {"found": False, "header": header}
        raise ValueError("new_jersey_profile_unrecognized_document")
    parsed_by_section: dict[str, Any] = {
        "found": True,
        "header": header,
        "education": [],
        "training": [],
        "certifications": [],
        "specialties": [],
        "languages": [],
        "privileges": [],
        "academic_appointments": [],
        "regulatory_actions": [],
    }
    for section_title, content_html in _iter_accordion_sections(html_text):
        _append_nj_section(parsed_by_section, section_title, content_html)
    return parsed_by_section
