# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Pure HTML section parser for Virginia Board of Medicine printable physician profiles."""

from __future__ import annotations

import html
import re
from typing import Any

from process.socrata_license_roster import clean_roster_text, parse_iso_or_mdy_date

_H1_RE = re.compile(r"<h1[^>]*>(.*?)</h1>", re.IGNORECASE | re.DOTALL)
_LICENSE_RE = re.compile(r"LICENSE\s*#\s*(?:<[^>]+>\s*)*([0-9]{9,10})", re.IGNORECASE)
_ISSUE_DATE_RE = re.compile(r"Issue\s+Date:\s*(?:<[^>]+>\s*)*([0-9]{1,2}/[0-9]{1,2}/[0-9]{4})", re.IGNORECASE)
_EXP_DATE_RE = re.compile(r"Expiration\s+Date:\s*(?:<[^>]+>\s*)*([0-9]{1,2}/[0-9]{1,2}/[0-9]{4})", re.IGNORECASE)
_STATUS_RE = re.compile(r"Status:\s*<b[^>]*>(.*?)</b>", re.IGNORECASE | re.DOTALL)
_RESBOX_SPLIT_RE = re.compile(r'<div\s+id=["\']resbox["\']\s*>', re.IGNORECASE)
_RESTITLE_OPEN_RE = re.compile(r'<div\s+id=["\']restitle["\']\s*>', re.IGNORECASE)
_DIV_TAG_RE = re.compile(r"<(/?)div\b[^>]*>", re.IGNORECASE)
_SUBTEXT_RE = re.compile(r'<div\s+id=["\']subtext["\']\s*>(.*?)</div>', re.IGNORECASE | re.DOTALL)
_NOTETEXT_RE = re.compile(r'<div\s+id=["\']notetext["\']\s*>(.*?)</div>', re.IGNORECASE | re.DOTALL)
_LAST_UPDATED_RE = re.compile(r"Last\s+Updated\s+([0-9]{1,2}/[0-9]{1,2}/[0-9]{4})", re.IGNORECASE)
_BR_RE = re.compile(r"<(?:br\s*/?|/(?:p|li|tr))>", re.IGNORECASE)
_DOUBLE_BR_RE = re.compile(r"<br\s*/?>\s*<br\s*/?>", re.IGNORECASE)
_TAG_RE = re.compile(r"<[^>]+>")
_YEAR_RE = re.compile(r"\b((?:19|20)[0-9]{2})\b")
_POSTGRAD_YEAR_RE = re.compile(
    r"Year\s+(Internship|Residency|Fellowship|Postgraduate(?:\s+Training)?)\s+Completed\s*:\s*([0-9]{4})?",
    re.IGNORECASE,
)
_CERT_INITIAL_RE = re.compile(r"Year\s+of\s+Initial\s+Certifications?\s*:\s*([^\n]+)", re.IGNORECASE)
_CERT_EXP_RE = re.compile(r"Current\s+Certification\s+Expires?\s*:\s*([^\n]+)", re.IGNORECASE)
_YEARS_IN_US_RE = re.compile(
    r"Years\s+in\s+Active\s+Clinical\s+Practice\s+Inside\s+US/Canada\s*:\s*([^\n]+)",
    re.IGNORECASE,
)
_YEARS_OUT_US_RE = re.compile(
    r"Years\s+in\s+Active\s+Clinical\s+Practice\s+Outside\s+US/Canada\s*:\s*([^\n]+)",
    re.IGNORECASE,
)
_NO_INFO_SENTINELS = (
    "none reported",
    "no notices or orders on file",
    "this practitioner has not provided any information",
    "practitioner has not provided information",
    "not reported",
)
_CREDENTIAL_SUFFIX_RE = re.compile(r",?\s*\b(?:M\.?D\.?|D\.?O\.?|D\.?P\.?M\.?)\s*$", re.IGNORECASE)
_GENERATIONAL_SUFFIX_RE = re.compile(r"(?:,\s*|\s+)(Jr\.?|Sr\.?|II|III|IV|V)\s*$", re.IGNORECASE)


def _strip_tags(fragment: str) -> str:
    return clean_roster_text(html.unescape(_TAG_RE.sub(" ", fragment)))


def _html_lines(fragment: str) -> list[str]:
    collapsed = re.sub(r"[\r\n]+", " ", fragment)
    with_newlines = _BR_RE.sub("\n", collapsed)
    plain = html.unescape(_TAG_RE.sub(" ", with_newlines))
    return [clean_roster_text(line) for line in plain.splitlines() if clean_roster_text(line)]


def _parse_one_publication(lines: list[str], last_updated: str | None) -> dict[str, Any]:
    title = lines[0]
    journal: str | None = None
    volume: str | None = None
    pub_date: str | None = None
    url: str | None = None
    for line in lines[1:]:
        lowered = line.casefold()
        if lowered.startswith("volume:"):
            volume = clean_roster_text(line.split(":", 1)[1]) or None
            continue
        if lowered.startswith("date:"):
            pub_date = clean_roster_text(line.split(":", 1)[1]) or None
            continue
        if lowered.startswith(("http://", "https://")):
            url = line
            continue
        if journal is None:
            journal = line.rstrip(" .") or None
    summary_parts = [part for part in (title, journal, pub_date) if part]
    return {
        "text": " — ".join(summary_parts),
        "title": title,
        "journal": journal,
        "volume": volume,
        "date": pub_date,
        "url": url,
        "as_of": last_updated,
    }


def _parse_publications(body_html: str, last_updated: str | None) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    for block in _DOUBLE_BR_RE.split(body_html):
        lines = [line for line in _html_lines(block) if not _is_sentinel_text(line)]
        if lines:
            entries.append(_parse_one_publication(lines, last_updated))
    return entries


def _is_sentinel_text(text_value: str) -> bool:
    lowered = text_value.casefold().strip(" .:")
    if not lowered:
        return True
    return any(sentinel_marker in lowered for sentinel_marker in _NO_INFO_SENTINELS)


def _extract_restitle(chunk: str) -> tuple[str, int] | None:
    open_match = _RESTITLE_OPEN_RE.search(chunk)
    if not open_match:
        return None
    depth = 1
    for tag_match in _DIV_TAG_RE.finditer(chunk, open_match.end()):
        depth += -1 if tag_match.group(1) else 1
        if depth == 0:
            return chunk[open_match.end() : tag_match.start()], tag_match.end()
    return None


def _parse_section_blocks(html_text: str) -> list[dict[str, Any]]:
    chunks = _RESBOX_SPLIT_RE.split(html_text)
    sections: list[dict[str, Any]] = []
    for chunk in chunks[1:]:
        extracted = _extract_restitle(chunk)
        if extracted is None:
            continue
        title_block, title_end = extracted
        subtext_match = _SUBTEXT_RE.search(title_block)
        subtext = _strip_tags(subtext_match.group(1)) if subtext_match else ""
        updated_match = _LAST_UPDATED_RE.search(subtext)
        last_updated = parse_iso_or_mdy_date(updated_match.group(1)) if updated_match else None
        cleaned_title_html = _SUBTEXT_RE.sub(" ", title_block)
        cleaned_title_html = _NOTETEXT_RE.sub(" ", cleaned_title_html)
        title = _strip_tags(cleaned_title_html)
        body_html = chunk[title_end:]
        body_end = body_html.lower().rfind("</div>")
        if body_end != -1:
            body_html = body_html[:body_end]
        sections.append({"title": title, "last_updated": last_updated, "body_html": body_html})
    return sections


def _parse_education(body_html: str, last_updated: str | None) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    current_school: str | None = None
    for line in _html_lines(body_html):
        if _is_sentinel_text(line):
            continue
        if line.casefold().startswith("grad school:"):
            if current_school:
                entries.append({"school_name": current_school, "graduation_year": None, "as_of": last_updated})
            current_school = clean_roster_text(line.split(":", 1)[1])
        elif line.casefold().startswith("year completed:") and current_school:
            year_match = _YEAR_RE.search(line)
            grad_year = int(year_match.group(1)) if year_match else None
            entries.append({"school_name": current_school, "graduation_year": grad_year, "as_of": last_updated})
            current_school = None
    if current_school:
        entries.append({"school_name": current_school, "graduation_year": None, "as_of": last_updated})
    return entries


def _parse_postgrad_training(body_html: str, last_updated: str | None) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    buffered_lines: list[str] = []
    for line in _html_lines(body_html):
        if _is_sentinel_text(line):
            continue
        year_match = _POSTGRAD_YEAR_RE.search(line)
        if not year_match:
            buffered_lines.append(line)
            continue
        program_type = year_match.group(1).strip().casefold()
        completion_year = int(year_match.group(2)) if year_match.group(2) else None
        specialty = buffered_lines[0] if len(buffered_lines) >= 1 else ""
        institution = buffered_lines[1] if len(buffered_lines) >= 2 else ""
        location_text = " ".join(buffered_lines[2:]) if len(buffered_lines) >= 3 else ""
        buffered_lines = []
        if specialty or institution:
            entries.append(
                {
                    "program_type": program_type,
                    "specialty": specialty or None,
                    "institution": institution or None,
                    "location": location_text or None,
                    "completion_year": completion_year,
                    "as_of": last_updated,
                }
            )
    return entries


def _parse_board_certifications(body_html: str, last_updated: str | None) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    current_by_field: dict[str, Any] | None = None
    for line in _html_lines(body_html):
        if _is_sentinel_text(line):
            continue
        init_match = _CERT_INITIAL_RE.search(line)
        if init_match and current_by_field is not None:
            current_by_field["initial_year"] = clean_roster_text(init_match.group(1)) or None
            continue
        exp_match = _CERT_EXP_RE.search(line)
        if exp_match and current_by_field is not None:
            current_by_field["expiration"] = clean_roster_text(exp_match.group(1)) or None
            continue
        if current_by_field is not None:
            entries.append(current_by_field)
        current_by_field = {"name": line, "initial_year": None, "expiration": None, "as_of": last_updated}
    if current_by_field is not None:
        entries.append(current_by_field)
    return entries


def _parse_clinical_experience(body_html: str, last_updated: str | None) -> list[dict[str, Any]]:
    plain = "\n".join(_html_lines(body_html))
    entries: list[dict[str, Any]] = []
    for scope, pattern in (("inside_us_canada", _YEARS_IN_US_RE), ("outside_us_canada", _YEARS_OUT_US_RE)):
        match = pattern.search(plain)
        if match:
            years_text = clean_roster_text(match.group(1))
            if years_text and not _is_sentinel_text(years_text):
                entries.append({"scope": scope, "years": years_text, "as_of": last_updated})
    return entries


def _parse_academic_appointments(
    body_html: str,
    last_updated: str | None,
    *,
    scope: str,
) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    current_by_field: dict[str, Any] | None = None
    for line in _html_lines(body_html):
        if _is_sentinel_text(line):
            continue
        lowered = line.casefold()
        if lowered.startswith("rank:") and current_by_field is not None:
            current_by_field["rank"] = clean_roster_text(line.split(":", 1)[1]) or None
            continue
        if lowered.startswith("years:") and current_by_field is not None:
            current_by_field["years"] = clean_roster_text(line.split(":", 1)[1]) or None
            continue
        if current_by_field is not None:
            entries.append(current_by_field)
        current_by_field = {"institution": line, "rank": None, "years": None, "scope": scope, "as_of": last_updated}
    if current_by_field is not None:
        entries.append(current_by_field)
    return entries


def _parse_simple_list(body_html: str) -> list[str]:
    return [line for line in _html_lines(body_html) if not _is_sentinel_text(line)]


def _parse_sensitive_section(title: str, body_html: str, last_updated: str | None) -> list[dict[str, Any]]:
    lines = [
        line
        for line in _html_lines(body_html)
        if not _is_sentinel_text(line)
        and not line.casefold().startswith("the licensee has reported the following paid claims")
    ]
    if not lines:
        return []
    return [{"section": title, "summary": "; ".join(lines)[:500], "as_of": last_updated}]


def _split_display_name(raw_name: str) -> tuple[str, list[str], str]:
    cleaned = clean_roster_text(raw_name)
    without_credential = clean_roster_text(_CREDENTIAL_SUFFIX_RE.sub("", cleaned))
    suffix_match = _GENERATIONAL_SUFFIX_RE.search(without_credential)
    suffix = suffix_match.group(1).rstrip(".") if suffix_match else ""
    name_body = clean_roster_text(without_credential[: suffix_match.start()]) if suffix_match else without_credential
    tokens = [tok.strip(".,") for tok in re.split(r"[\s-]+", name_body) if tok.strip(".,")]
    return cleaned, tokens, suffix


def _parse_header(html_text: str) -> dict[str, Any]:
    h1_match = _H1_RE.search(html_text)
    raw_name = _strip_tags(h1_match.group(1)) if h1_match else ""
    display_name, name_tokens, suffix = _split_display_name(raw_name)
    lic_match = _LICENSE_RE.search(html_text)
    header_license = lic_match.group(1).zfill(10) if lic_match else None
    issue_match = _ISSUE_DATE_RE.search(html_text)
    exp_match = _EXP_DATE_RE.search(html_text)
    status_match = _STATUS_RE.search(html_text)
    return {
        "display_name": display_name,
        "full_name_tokens": name_tokens,
        "suffix": suffix,
        "header_license": header_license,
        "issue_date": parse_iso_or_mdy_date(issue_match.group(1)) if issue_match else None,
        "expiration_date": parse_iso_or_mdy_date(exp_match.group(1)) if exp_match else None,
        "status": _strip_tags(status_match.group(1)) if status_match else "",
    }


_SENSITIVE_SECTION_TOKENS = (
    "felony conviction",
    "actions taken by states",
    "notices and orders",
    "paid claims",
)


def _append_section(parsed_by_section: dict[str, Any], section: dict[str, Any]) -> None:
    title_key = section["title"].casefold()
    body_html = section["body_html"]
    last_updated = section["last_updated"]
    if "post grad school" in title_key:
        parsed_by_section["training"].extend(_parse_postgrad_training(body_html, last_updated))
        return
    if "osteopathic, or podiatric school" in title_key or "medical, osteopathic" in title_key:
        parsed_by_section["education"].extend(_parse_education(body_html, last_updated))
        return
    if title_key.startswith("board certification"):
        parsed_by_section["certifications"].extend(_parse_board_certifications(body_html, last_updated))
        return
    if "hospital affiliations" in title_key:
        scope = "out_of_state" if "other than virginia" in title_key else "in_state"
        parsed_by_section["privileges"].extend(
            {"facility_name": facility, "scope": scope, "as_of": last_updated}
            for facility in _parse_simple_list(body_html)
        )
        return
    if "self-designated practice areas" in title_key:
        parsed_by_section["specialties"].extend(
            {"text": area, "as_of": last_updated} for area in _parse_simple_list(body_html)
        )
        return
    if "years in active clinical practice" in title_key:
        parsed_by_section["professional_experience"].extend(_parse_clinical_experience(body_html, last_updated))
        return
    if title_key.startswith("academic appointments"):
        scope = "non_us" if "non-us" in title_key else "us"
        parsed_by_section["academic_appointments"].extend(
            _parse_academic_appointments(body_html, last_updated, scope=scope)
        )
        return
    if title_key.startswith("publications"):
        parsed_by_section["publications"].extend(_parse_publications(body_html, last_updated))
        return
    if any(token in title_key for token in _SENSITIVE_SECTION_TOKENS):
        parsed_by_section["regulatory_actions"].extend(
            _parse_sensitive_section(section["title"], body_html, last_updated)
        )


def parse_va_profile_html(html_text: str) -> dict[str, Any]:
    """Parse one Virginia BOM print_report.asp HTML document into structured profile sections."""
    header = _parse_header(html_text)
    if header["header_license"] is None:
        if "practitioner has not provided information" in html_text.casefold():
            return {"found": False, "header": header}
        raise ValueError("virginia_profile_unrecognized_document")
    parsed_by_section: dict[str, Any] = {
        "found": True,
        "header": header,
        "education": [],
        "training": [],
        "certifications": [],
        "privileges": [],
        "specialties": [],
        "professional_experience": [],
        "academic_appointments": [],
        "publications": [],
        "regulatory_actions": [],
    }
    if parsed_by_section["found"]:
        for section in _parse_section_blocks(html_text):
            _append_section(parsed_by_section, section)
    return parsed_by_section
